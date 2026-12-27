from __future__ import annotations

import datetime
import decimal
import errno
import io
import os
import shutil
import traceback
import uuid
from collections.abc import Iterator
from contextlib import contextmanager
from pathlib import Path
from typing import Any, Dict, List, Optional, Tuple, Union

from mage_ai.data.constants import InputDataType, VariableType
from mage_ai.data.models.manager import DataManager
from mage_ai.data.tabular.models import BatchSettings
from mage_ai.data.tabular.reader import read_metadata
from mage_ai.data_cleaner.shared.utils import is_geo_dataframe, is_spark_dataframe
from mage_ai.data_preparation.models.constants import (
    DATAFRAME_ANALYSIS_KEYS,
    DATAFRAME_SAMPLE_COUNT,
    DATAFRAME_SAMPLE_MAX_COLUMNS,
    VARIABLE_DIR,
)
from mage_ai.data_preparation.models.utils import (  # dask_from_pandas,
    AMBIGUOUS_COLUMN_TYPES,
    CATEGORY_CODES_COLUMN_TYPE,
    COLLECTION_COLUMN_TYPES,
    DECIMAL_COLUMN_TYPE,
    FLOAT_COLUMN_TYPE,
    OBJECT_JSON_COLUMN_TYPE,
    OBJECT_SCALARS_COLUMN_TYPE,
    STRING_SERIALIZABLE_COLUMN_TYPES,
    TIMETZ_COLUMN_TYPE,
    UUID_COLUMN_TYPE,
    cast_column_types,
    decode_column_labels,
    deserialize_columns,
    deserialize_complex,
    encode_categories,
    encode_column_labels,
    infer_variable_type,
    is_basic_iterable,
    needs_object_json,
    object_scalars,
    pad_safe,
    resolve_object_paths,
    restorable_dtype,
    restore_categories,
    restore_column_dtypes,
    restore_padded_dtype,
    serialize_columns,
    serialize_complex,
    should_deserialize_pandas,
    should_serialize_pandas,
    stores_category_codes,
)
from mage_ai.data_preparation.models.variables import table_files
from mage_ai.data_preparation.models.variables.constants import (
    DATAFRAME_COLUMN_TYPES_FILE,
    DATAFRAME_CSV_FILE,
    DATAFRAME_PANDAS_METADATA_FILE,
    DATAFRAME_PARQUET_FILE,
    DATAFRAME_PARQUET_SAMPLE_FILE,
    DATAFRAME_POLARS_LAZY_FILE,
    JOBLIB_FILE,
    JOBLIB_OBJECT_FILE,
    JSON_FILE,
    JSON_SAMPLE_FILE,
    METADATA_FILE,
    RESOURCE_USAGE_FILE,
    UBJSON_MODEL_FILENAME,
)
from mage_ai.data_preparation.models.variables.summarizer import get_part_uuids
from mage_ai.data_preparation.storage.base_storage import BaseStorage
from mage_ai.data_preparation.storage.local_storage import LocalStorage
from mage_ai.settings.repo import get_variables_dir
from mage_ai.shared.array import is_iterable
from mage_ai.shared.environments import is_debug
from mage_ai.shared.hash import flatten_dict
from mage_ai.shared.loaded import lazy_module
from mage_ai.shared.outputs import load_custom_object, save_custom_object
from mage_ai.shared.parsers import deserialize_matrix, sample_output, serialize_matrix
from mage_ai.shared.utils import clean_name
from mage_ai.system.memory.manager import MemoryManager
from mage_ai.system.models import ResourceUsage
from mage_ai.system.storage.utils import size_of_path

np = lazy_module('numpy')
pd = lazy_module('pandas')
pl = lazy_module('polars')
scipy = lazy_module('scipy')

# Renames tried when other writers of the same variable keep replacing its directory.
SWAP_ATTEMPTS = 5



def _is_arrow_conversion_error(error: BaseException) -> bool:
    """Whether Arrow refused a value's type (not a disk or permission error)."""
    import pyarrow as pa

    return isinstance(error, (pa.ArrowInvalid, pa.ArrowTypeError, pa.ArrowNotImplementedError))

class Variable:
    def __init__(
        self,
        uuid: str,
        pipeline_path: str,
        block_uuid: str,
        partition: Optional[str] = None,
        skip_check_variable_type: Optional[bool] = None,
        spark: Optional[Any] = None,
        storage: Optional[BaseStorage] = None,
        variable_type: Optional[VariableType] = None,
        variable_types: Optional[List[VariableType]] = None,
        clean_block_uuid: bool = True,
        validate_pipeline_path: bool = False,
        input_data_types: Optional[List[InputDataType]] = None,
        resource_usage: Optional[ResourceUsage] = None,
        read_batch_settings: Optional[BatchSettings] = None,
        read_chunks: Optional[List] = None,
        variables_dir: Optional[str] = None,
        write_batch_settings: Optional[BatchSettings] = None,
        write_chunks: Optional[List] = None,
    ) -> None:
        self.uuid = uuid
        if storage is None:
            self.storage = LocalStorage()
        else:
            self.storage = storage

        if validate_pipeline_path and not self.storage.path_exists(pipeline_path):
            raise Exception(f'Pipeline path {pipeline_path} does not exist.')

        self.pipeline_path = pipeline_path
        self.block_uuid = block_uuid
        self.block_dir_name = clean_name(self.block_uuid) if clean_block_uuid else self.block_uuid
        self.partition = partition
        self.variable_dir_path = os.path.join(
            pipeline_path,
            VARIABLE_DIR,
            partition or '',
            self.block_dir_name,
        )
        if not self.storage.path_exists(self.variable_dir_path):
            self.storage.makedirs(self.variable_dir_path)

        self._data_manager = None
        self._part_uuids = None
        self._parts = None
        self._resource_usage = resource_usage

        self.input_data_types = input_data_types
        self.read_batch_settings = read_batch_settings
        self.read_chunks = read_chunks
        self.variables_dir = variables_dir or get_variables_dir()
        self.write_batch_settings = write_batch_settings
        self.write_chunks = write_chunks

        self.variable_type = variable_type
        self.variable_types = variable_types or []

        if not skip_check_variable_type:
            self.check_variable_type(spark=spark)

    @classmethod
    def dir_path(cls, pipeline_path, block_uuid):
        return os.path.join(pipeline_path, VARIABLE_DIR, clean_name(block_uuid))

    @property
    def variable_path(self):
        staging_path = getattr(self, '_staging_path', None)
        if staging_path:
            return staging_path
        return os.path.join(self.variable_dir_path, self.uuid or '')

    @contextmanager
    def __staged_write(self):
        """
        Write the variable's files into a staging directory and swap it in when every
        file is written. A write that fails or is killed partway used to leave new files
        next to old ones, such as new column types beside the previous data. The staging
        directory starts with a dot, which variable listings skip.

        Objects in S3 and GCS are written in place.
        """
        if not isinstance(self.storage, LocalStorage) or not self.uuid:
            yield
            return

        final_path = self.variable_path
        # Next to the final directory: dynamic block outputs have uuids such as
        # output_0/0, whose parent is another variable's directory.
        parent_path, name = os.path.split(final_path.rstrip(os.sep))
        os.makedirs(parent_path, exist_ok=True)
        staging_path = os.path.join(parent_path, f'.{name}.{uuid.uuid4().hex[:8]}.staging')
        os.makedirs(staging_path)
        self._staging_path = staging_path
        try:
            yield
            # Resource usage recorded the staging path; it describes the final one.
            if self.resource_usage:
                for attribute in ('directory', 'path'):
                    value = getattr(self.resource_usage, attribute, None)
                    if isinstance(value, str) and value.startswith(staging_path):
                        setattr(
                            self.resource_usage,
                            attribute,
                            final_path + value[len(staging_path):],
                        )
                self.__write_resource_usage()
        except BaseException:
            shutil.rmtree(staging_path, ignore_errors=True)
            raise
        finally:
            self._staging_path = None

        self.__swap_in(staging_path, final_path)

    @staticmethod
    def __swap_in(staging_path: str, final_path: str) -> None:
        """
        Moves the staging directory to the final path, replacing the directory there.
        Another process writing the same variable can put its directory in place between
        two renames; the rename then failed with "Directory not empty" and the block run
        failed. The newer directory is moved aside and the rename tried again, so the last
        writer wins.
        """
        previous_paths = []
        try:
            for attempt in range(SWAP_ATTEMPTS):
                if os.path.isdir(final_path):
                    previous_path = f'{staging_path}.previous{attempt}'
                    try:
                        os.rename(final_path, previous_path)
                        previous_paths.append(previous_path)
                    except FileNotFoundError:
                        # The other writer moved it first.
                        pass
                try:
                    os.rename(staging_path, final_path)
                    return
                except OSError as error:
                    taken = error.errno in (errno.ENOTEMPTY, errno.EEXIST)
                    if not taken or attempt == SWAP_ATTEMPTS - 1:
                        raise
        except BaseException:
            shutil.rmtree(staging_path, ignore_errors=True)
            raise
        finally:
            for previous_path in previous_paths:
                shutil.rmtree(previous_path, ignore_errors=True)

    @property
    def metadata_path(self):
        return os.path.join(self.variable_path, METADATA_FILE)

    def resource_usage_path(self, index: Optional[int] = None) -> str:
        return os.path.join(
            self.variable_path, str(index) if index is not None else '', RESOURCE_USAGE_FILE
        )

    @property
    def data_manager(self) -> Optional[DataManager]:
        if self._data_manager is None:
            self._data_manager = DataManager(
                input_data_types=self.input_data_types,
                read_batch_settings=self.read_batch_settings,
                read_chunks=self.read_chunks,
                storage=self.storage,
                uuid=self.__scope_uuid(),
                variable_dir_path=self.variable_dir_path,
                variable_path=self.variable_path,
                variables_dir=self.variables_dir,
                variable_type=self.variable_type,
                variable_types=self.variable_types,
                write_batch_settings=self.write_batch_settings,
                write_chunks=self.write_chunks,
            )
        return self._data_manager

    @property
    def resource_usage(self) -> ResourceUsage:
        if self._resource_usage is None:
            self._resource_usage = ResourceUsage()
        return self._resource_usage

    @property
    def part_uuids(self) -> Optional[List[str]]:
        if self._part_uuids is not None:
            return self._part_uuids

        self._part_uuids = get_part_uuids(self)
        if self._part_uuids is not None:
            self._part_uuids = sorted(self._part_uuids)

        return self._part_uuids

    def get_resource_usage(self, index: Optional[int] = None) -> Optional[ResourceUsage]:
        if self.storage.path_exists(self.resource_usage_path(index)):
            try:
                data = self.storage.read_json_file(
                    self.resource_usage_path(index),
                    default_value={},
                    raise_exception=False,
                )
                if data:
                    self._resource_usage = ResourceUsage.load(**{
                        **self.resource_usage.to_dict(),
                        **data,
                    })
            except Exception as err:
                print(f'[ERROR] Variable.resource_usage: {err}')
        return self.resource_usage

    def get_analysis(self, index: Optional[int] = None) -> Dict[str, Dict]:
        return self.__read_dataframe_analysis(
            dataframe_analysis_keys=['statistics'],
            index=index,
        )

    def check_variable_type(self, spark: Optional[Any] = None) -> Optional[VariableType]:
        """
        If the variable has a metadata file, read the variable type from the metadata file.
        Fallback to inferring variable type based on data in the storage.
        """
        if self.variable_type is None:
            try:
                if self.storage.path_exists(self.metadata_path):
                    metadata = self.storage.read_json_file(
                        self.metadata_path, raise_exception=is_debug()
                    )
                    self.variable_type = metadata.get('type')
                    if self.variable_type:
                        self.variable_type = VariableType(self.variable_type)
                    self.variable_types = metadata.get('types') or []
                    self.variable_types = [
                        VariableType(t) for t in (self.variable_types or []) if t is not None
                    ]
            except Exception:
                traceback.print_exc()

        if (
            self.variable_type is None
            and not self.variable_types
            and self.__memory_manager_v2_enabled
            and self.part_uuids is not None
            and len(self.part_uuids) >= 1
        ):
            try:
                variable_types = []
                for part_uuid in self.part_uuids:
                    path = os.path.join(self.variable_path, str(part_uuid), METADATA_FILE)
                    if self.storage.path_exists(path):
                        metadata = self.storage.read_json_file(path, raise_exception=is_debug())
                        var_type = metadata.get('type')
                        if var_type:
                            variable_types.append(var_type)
                if len(variable_types) >= 1:
                    self.variable_type = VariableType.ITERABLE
                    self.variable_types = [VariableType(t) for t in (variable_types or [])]
                    self.write_metadata()
            except Exception:
                traceback.print_exc()

        if self.variable_type is None and self.storage.path_exists(
            os.path.join(self.variable_path, DATAFRAME_PARQUET_FILE)
        ):
            # If parquet file exists for given variable, set the variable type to DATAFRAME
            self.variable_type = VariableType.DATAFRAME
        elif (
            self.variable_type is None
            and len(self.storage.listdir(self.variable_path, suffix='.parquet')) > 0
            and spark is not None
        ):
            self.variable_type = VariableType.SPARK_DATAFRAME

        return self.variable_type

    def convert_parquet_to_csv(self):
        """
        For DATAFRAME variable, convert parquet files to csv files. Used in R blocks.
        """
        if self.variable_type != VariableType.DATAFRAME:
            return
        csv_file_path = os.path.join(self.variable_path, DATAFRAME_CSV_FILE)
        if self.storage.path_exists(csv_file_path):
            return
        df = self.__read_parquet()
        self.storage.write_csv(df, csv_file_path)

    def delete(self) -> None:
        """
        Delete the variable data.
        """
        if self.variable_type is None and self.storage.path_exists(
            os.path.join(self.variable_dir_path, f'{self.uuid}', DATAFRAME_PARQUET_FILE)
        ):
            # If parquet file exists for given variable, set the variable type to DATAFRAME
            self.variable_type = VariableType.DATAFRAME
        if self.variable_type == VariableType.DATAFRAME:
            self.__delete_parquet()
        elif self.variable_type == VariableType.DATAFRAME_ANALYSIS:
            return self.__delete_dataframe_analysis()

        # TODO (dangerous): How do we delete other variable types?

        return self.__delete_json()

    def data_exists(self) -> bool:
        path = self.__data_file_path()
        num_rows = self.__parquet_num_rows(path)
        parts = self.part_uuids
        return (
            (parts is not None and len(parts) >= 1)
            or (num_rows is not None and num_rows >= 1)
            or self.storage.path_exists(path)
        )

    def is_partial_data_readable(
        self, part_uuid: Optional[Union[int, str]] = None, path: Optional[str] = None
    ) -> bool:
        """
        We can only read partial data if 1 of the following criteria is met:
            - The variable has parts: e.g. output_0/0, output_0/1, output_0/2, etc
            - The variable is stored as a parquet file
        """

        return self.__memory_manager_v2_enabled and (
            self.__is_part_readable(part_uuid) or self.__is_parquet_readable(path)
        )

    def read_partial_data(
        self,
        batch_settings: Optional[BatchSettings] = None,
        chunks: Optional[List] = None,
        input_data_types: Optional[List[InputDataType]] = None,
        part_uuid: Optional[Union[int, str]] = None,
        sample: bool = False,
        sample_count: Optional[int] = None,
        spark: Optional[Any] = None,
    ) -> Any:
        """
        We can only read partial data if:
            - The variable has parts: e.g. output_0/0, output_0/1, output_0/2, etc
            - The variable is stored as a parquet file
        """
        if part_uuid is not None and self.__is_part_readable(part_uuid):
            variable = self.__class__(
                os.path.join(self.uuid, str(part_uuid)),
                self.pipeline_path,
                self.block_uuid,
                clean_block_uuid=False,
                input_data_types=input_data_types or self.input_data_types,
                partition=self.partition,
                read_batch_settings=batch_settings or self.read_batch_settings,
                read_chunks=chunks or self.read_chunks,
                resource_usage=self.resource_usage,
                storage=self.storage,
                validate_pipeline_path=False,
                # DO NOT PASS variable_types
                # this in or else the data_manager will add its own part to the path
                # variable_type=self.variable_type,
                # variable_types=self.variable_types,
                variables_dir=self.variables_dir,
                write_batch_settings=self.write_batch_settings,
                write_chunks=self.write_chunks,
            )

            return variable.read_data()
        elif self.__is_parquet_readable():
            data_manager = self.__class__(
                self.uuid,
                self.pipeline_path,
                self.block_uuid,
                clean_block_uuid=False,
                input_data_types=input_data_types or self.input_data_types,
                partition=self.partition,
                read_batch_settings=batch_settings or self.read_batch_settings,
                read_chunks=chunks or self.read_chunks,
                resource_usage=self.resource_usage,
                storage=self.storage,
                validate_pipeline_path=False,
                variable_type=self.variable_type,
                variable_types=self.variable_types,
                variables_dir=self.variables_dir,
                write_batch_settings=self.write_batch_settings,
                write_chunks=self.write_chunks,
            ).data_manager
            if data_manager:
                return data_manager.read_sync(
                    part=int(part_uuid) if part_uuid is not None else None
                )

    def read_data(
        self,
        dataframe_analysis_keys: Optional[List[str]] = None,
        raise_exception: bool = False,
        sample: bool = False,
        sample_count: Optional[int] = None,
        spark: Optional[Any] = None,
    ) -> Any:
        """
        Used by
            block.get_outputs
                WebSocker server sending block output to the IDE
            fetch_input_variables
                pipeline.get_block_variable
        """

        def __read(
            dataframe_analysis_keys=dataframe_analysis_keys,
            raise_exception=raise_exception,
            sample=sample,
            sample_count=sample_count,
            spark=spark,
        ):
            return self.__read_data(
                dataframe_analysis_keys=dataframe_analysis_keys,
                raise_exception=raise_exception,
                sample=sample,
                sample_count=sample_count,
                spark=spark,
            )

        # if self.__memory_manager_v2_enabled and False:
        #     with MemoryManager(scope_uuid=self.__scope_uuid(), process_uuid='variable.read_data'):
        #         return __read()
        return __read()

    def __read_data(
        self,
        dataframe_analysis_keys: Optional[List[str]] = None,
        raise_exception: bool = False,
        sample: bool = False,
        sample_count: Optional[int] = None,
        spark: Optional[Any] = None,
    ) -> Any:
        """
        Read variable data.
        Args:
            dataframe_analysis_keys (List[str], optional): For DATAFRAME_ANALYSIS variable,
                only read the selected keys.
            raise_exception (bool, optional): Whether to raise exception when reading variable
                data fails. Defaults to false.
            sample (bool, optional): Whether to sample the rows of a dataframe, used for
                DATAFRAME variable.
            sample_count (int, optional): The number of rows to sample, used for
                DATAFRAME variable.
            spark (None, optional): Spark context, used to read SPARK_DATAFRAME variable.
        """
        if (
            sample
            and self.part_uuids is not None
            and len(self.part_uuids) >= 1
            and self.is_partial_data_readable(self.part_uuids[0])
        ):
            return self.read_partial_data(
                part_uuid=self.part_uuids[0],
                sample=sample,
                sample_count=sample_count,
                spark=spark,
            )
        elif self.data_manager and self.data_manager.readable():
            try:
                data = self.data_manager.read_sync(
                    sample=sample,
                    sample_count=sample_count,
                )
            except FileNotFoundError as err:
                print(f'[ERROR] Variable.read_data: {err}\n{traceback.format_exc()}')
                print(f'variable_type:     {self.variable_type}')
                print(f'variable_types:    {self.variable_types}')
                print(f'variable_uuid:     {self.uuid}')
                print(f'variable_dir_path: {self.variable_dir_path}')
                print(f'variable_path:     {self.variable_path}')
                print('Data sources:')
                for source in self.data_manager.data_source:
                    print(f'  {source}')
                print('\n')

                traceback.print_exc()
                if raise_exception:
                    raise
                return None
            return data

        if (
            self.variable_type == VariableType.DATAFRAME
            or self.variable_type == VariableType.SERIES_PANDAS
        ):
            return self.__read_parquet(
                raise_exception=raise_exception,
                sample=sample,
                sample_count=sample_count,
            )
        elif self.variable_type == VariableType.POLARS_DATAFRAME:
            return self.__read_polars_parquet(
                raise_exception=raise_exception,
                sample=sample,
                sample_count=sample_count,
            )
        elif self.variable_type == VariableType.SPARK_DATAFRAME:
            return self.__read_spark_parquet(sample=sample, sample_count=sample_count, spark=spark)
        elif self.variable_type == VariableType.GEO_DATAFRAME:
            return self.__read_geo_dataframe(sample=sample, sample_count=sample_count)
        elif self.variable_type == VariableType.DATAFRAME_ANALYSIS:
            return self.__read_dataframe_analysis(dataframe_analysis_keys=dataframe_analysis_keys)
        else:
            data = self.__should_load_object()
            if data is not None:
                return data

            data = self.__read_json(raise_exception=raise_exception, sample=sample)

            if self.variable_type == VariableType.MATRIX_SPARSE:
                data = self.__read_matrix_sparse(data, sample=sample, sample_count=sample_count)
            elif (
                VariableType.DICTIONARY_COMPLEX == self.variable_type
                or VariableType.LIST_COMPLEX == self.variable_type
            ):
                data = self.__read_complex_object(data)

            return data

    async def read_data_async(
        self,
        dataframe_analysis_keys: Optional[List[str]] = None,
        sample: bool = False,
        sample_count: Optional[int] = None,
        spark: Optional[Any] = None,
        limit_parts: Optional[int] = None,
        input_data_types: Optional[List[InputDataType]] = None,
    ) -> Any:
        """
        Used by
            block.to_dict_async
                GET /pipelines/[:uuid]
        """

        async def __read(
            dataframe_analysis_keys=dataframe_analysis_keys,
            limit_parts=limit_parts,
            sample=sample,
            sample_count=sample_count,
            spark=spark,
        ):
            return await self.__read_data_async(
                dataframe_analysis_keys=dataframe_analysis_keys,
                limit_parts=limit_parts,
                sample=sample,
                sample_count=sample_count,
                spark=spark,
            )

        # if self.__memory_manager_v2_enabled and False:
        #     with MemoryManager(
        #         scope_uuid=self.__scope_uuid(), process_uuid='variable.read_data_async'
        #     ):
        #         data = await __read()
        # else:
        #     data = await __read()

        return await __read()

    async def __read_data_async(
        self,
        dataframe_analysis_keys: Optional[List[str]] = None,
        limit_parts: Optional[int] = None,
        sample: bool = False,
        sample_count: Optional[int] = None,
        spark: Optional[Any] = None,
    ) -> Any:
        """
        Read variable data asynchronously.

        Args:
            dataframe_analysis_keys (List[str], optional): For DATAFRAME_ANALYSIS variable,
                only read the selected keys.
            sample (bool, optional): Whether to sample the rows of a dataframe, used for
                DATAFRAME variable.
            sample_count (int, optional): The number of rows to sample, used for
                DATAFRAME variable.
            spark (None, optional): Spark context, used to read SPARK_DATAFRAME variable.

        Used by
            block.to_dict_async
                GET /pipelines/[:uuid]
        """
        if (
            sample
            and self.part_uuids is not None
            and len(self.part_uuids) >= 1
            and self.is_partial_data_readable(self.part_uuids[0])
        ):
            return self.read_partial_data(
                part_uuid=self.part_uuids[0],
                sample=sample,
                sample_count=sample_count,
                spark=spark,
            )
        elif self.data_manager and self.data_manager.readable():
            try:
                data = await self.data_manager.read_async(
                    limit_parts=limit_parts,
                    sample=sample,
                    sample_count=sample_count,
                )
                return data
            except FileNotFoundError as err:
                print(f'[ERROR] Variable.read_data: {err}\n{traceback.format_exc()}')
                print(f'variable_type:     {self.variable_type}')
                print(f'variable_types:    {self.variable_types}')
                print(f'variable_uuid:     {self.uuid}')
                print(f'variable_dir_path: {self.variable_dir_path}')
                print(f'variable_path:     {self.variable_path}')
                print('Data sources:')
                for source in self.data_manager.data_source:
                    print(f'  {source}')
                print('\n')

                traceback.print_exc()
                return None

        if (
            self.variable_type == VariableType.DATAFRAME
            or self.variable_type == VariableType.SERIES_PANDAS
        ):
            return self.__read_parquet(sample=sample, sample_count=sample_count)
        elif self.variable_type == VariableType.POLARS_DATAFRAME:
            return self.__read_polars_parquet(
                sample=sample,
                sample_count=sample_count,
            )
        elif self.variable_type == VariableType.SPARK_DATAFRAME:
            return self.__read_spark_parquet(sample=sample, sample_count=sample_count, spark=spark)
        elif self.variable_type == VariableType.DATAFRAME_ANALYSIS:
            return await self.__read_dataframe_analysis_async(
                dataframe_analysis_keys=dataframe_analysis_keys,
            )
        else:
            data = self.__should_load_object()
            if data is not None:
                return data

            data = await self.__read_json_async(sample=sample)

            if self.variable_type == VariableType.MATRIX_SPARSE:
                data = self.__read_matrix_sparse(data, sample=sample, sample_count=sample_count)
            elif (
                VariableType.DICTIONARY_COMPLEX == self.variable_type
                or VariableType.LIST_COMPLEX == self.variable_type
            ):
                data = self.__read_complex_object(data)

            return data

    def __read_complex_object(self, data: Union[Dict, List]) -> Union[Dict, List]:
        column_types_filename = os.path.join(self.variable_path, DATAFRAME_COLUMN_TYPES_FILE)
        if self.storage.path_exists(column_types_filename):
            column_types = resolve_object_paths(
                self.storage.read_json_file(column_types_filename),
                self.variable_path,
            )
            data = deserialize_complex(
                data,
                column_types,
                unflatten=isinstance(data, dict),
            )

        return data

    def __save_complex_object(self, data: Union[Dict, List]) -> Union[Dict, List]:
        data, column_types = serialize_complex(
            flatten_dict(data) if isinstance(data, dict) else data,
            save_path=self.variable_path,
        )

        self.storage.write_json_file(
            os.path.join(self.variable_path, DATAFRAME_COLUMN_TYPES_FILE), column_types
        )
        self.resource_usage.update_attributes(
            directory=self.variable_path,
            size=size_of_path(self.variable_path),
        )

        return data

    async def __save_complex_object_async(self, data: Union[Dict, List]) -> Union[Dict, List]:
        data, column_types = serialize_complex(
            flatten_dict(data) if isinstance(data, dict) else data,
            save_path=self.variable_path,
        )
        await self.storage.write_json_file_async(
            os.path.join(self.variable_path, DATAFRAME_COLUMN_TYPES_FILE),
            column_types,
        )

        self.resource_usage.update_attributes(
            directory=self.variable_path,
            size=size_of_path(self.variable_path),
        )

        return data

    def __should_save_object(self, data: Any) -> Dict[str, Any]:
        data, full_path = save_custom_object(
            data, self.variable_path, variable_type=self.variable_type
        )

        self.resource_usage.update_attributes(
            directory=self.variable_path,
            size=size_of_path(self.variable_path),
        )

        return data

    def __should_load_object(self) -> Optional[Any]:
        return load_custom_object(self.variable_path, self.variable_type)

    @contextmanager
    def open_to_write(self, filename: str):
        if not self.storage.isdir(self.variable_path):
            self.storage.makedirs(self.variable_path, exist_ok=True)

        with self.storage.open_to_write(self.full_path(filename)) as fi:
            yield fi

    def full_path(self, filename: Optional[str] = None) -> str:
        if filename:
            return os.path.join(self.variable_path, filename)

        return self.variable_path

    def write_data(self, data: Any) -> None:
        if self.__memory_manager_v2_enabled and False:
            with MemoryManager(scope_uuid=self.__scope_uuid(), process_uuid='variable.write_data'):
                self.__write_data(data)
        else:
            self.__write_data(data)

    def __write_data(self, data: Any) -> None:
        """
        Write variable data to the persistent storage.

        Args:
            data (Any): Variable data to be written to storage.

        Used by:
            VariableManager
        """
        if self.data_manager and self.data_manager.writeable(data):
            metadata = self.data_manager.write_sync(data)
            if metadata:
                self.__write_dataframe_analysis(
                    dict(
                        statistics=dict(
                            original_row_count=metadata.get('rows'),
                            original_column_count=metadata.get('columns'),
                        ),
                    )
                )
            self.resource_usage.update_attributes(
                directory=self.data_manager.resource_usage.directory,
                size=self.data_manager.resource_usage.size,
            )
        else:
            if isinstance(data, pd.Series) and self.variable_type != VariableType.SERIES_PANDAS:
                data = data.to_list()

            # A type read from an earlier output's metadata must not decide how a frame of
            # the other library is written; a block can switch between pandas and Polars.
            # A GeoDataFrame is a pandas DataFrame too; it was written as one, and came
            # back without its geometry type and coordinate reference system.
            if is_geo_dataframe(data):
                self.variable_type = VariableType.GEO_DATAFRAME
            elif isinstance(data, pd.DataFrame) and self.variable_type in (
                None,
                VariableType.POLARS_DATAFRAME,
                VariableType.GEO_DATAFRAME,
            ):
                self.variable_type = VariableType.DATAFRAME
            elif isinstance(data, (pl.DataFrame, pl.LazyFrame)) and self.variable_type in (
                None,
                VariableType.DATAFRAME,
                VariableType.CUSTOM_OBJECT,
            ):
                self.variable_type = VariableType.POLARS_DATAFRAME
            elif is_spark_dataframe(data):
                self.variable_type = VariableType.SPARK_DATAFRAME
            elif is_geo_dataframe(data):
                self.variable_type = VariableType.GEO_DATAFRAME

            # Dataframe analysis variables share the same uuid as the original dataframe variable
            # so we won't write the metadata file for them
            if self.variable_type == VariableType.DATAFRAME_ANALYSIS:
                self.__write_dataframe_analysis(data)
                return

            with self.__staged_write():
                data = self.__write_by_type(data)
                self.__write_shared_files(data)
            return

        self.__write_shared_files(data)

    def __write_dataframe_or_pickle(self, data: Any) -> Any:
        """
        A pandas DataFrame as Parquet; one Parquet cannot hold (a column of the block's own
        objects, repeated column names) with pickle instead, as any other object: such a
        frame failed the block run (Q0). The next blocks receive it as it was; the log says
        why it is not Parquet.
        """
        columns = getattr(data, 'columns', None)
        # Compared as text, as Parquet names them: 1 and '1' collide too.
        names = pd.Index([str(column) for column in columns]) if columns is not None else None
        duplicated = names[names.duplicated()].unique().tolist() if names is not None else []
        if duplicated:
            reason = (f'two or more columns are named {", ".join(map(repr, duplicated[:5]))} '
                      'as text, which Parquet does not allow')
        else:
            try:
                self.__write_parquet(data)
                return data
            except Exception as error:
                if not _is_arrow_conversion_error(error):
                    raise
                reason = ('a column cannot be stored as Parquet '
                          f'({str(error).splitlines()[0][:200]})')
        print(f'[WARNING] Output {self.uuid}: {reason}; it is stored with pickle, so the next '
              'blocks receive it as it is, but SQL and other languages cannot read it.')
        for name in (DATAFRAME_PARQUET_FILE, DATAFRAME_PARQUET_SAMPLE_FILE,
                     DATAFRAME_COLUMN_TYPES_FILE, DATAFRAME_PANDAS_METADATA_FILE):
            path = os.path.join(self.variable_path, name)
            if self.storage.path_exists(path):
                self.storage.remove(path)
        self.variable_type = VariableType.CUSTOM_OBJECT
        data = self.__should_save_object(data)
        self.__write_json(data)
        return data

    def __pickle_instead_of_json(self, original: Any, error: Exception) -> Any:
        """
        A value JSON cannot hold, pickled whole (Q0). Only a real pickle counts: when the
        value cannot be pickled either (a lock, an open connection), the block fails here,
        with why, instead of the next block receiving a description of it.
        """
        reason = str(error.__cause__ or error).splitlines()[0][:200]
        data, full_path = save_custom_object(
            original, self.variable_path, variable_type=VariableType.CUSTOM_OBJECT,
        )
        if full_path is None:
            raise ValueError(
                f'Output {self.uuid} cannot be stored: JSON cannot hold it ({reason}) and it '
                'cannot be pickled. Return a table (pandas or Polars), JSON values (dicts, '
                'lists, numbers, strings) or a file path instead.'
            ) from error
        print(f'[WARNING] Output {self.uuid} cannot be stored as JSON ({reason}); it is stored '
              'with pickle, so the next blocks receive it as it is, but SQL and other '
              'languages cannot read it.')
        self.variable_type = VariableType.CUSTOM_OBJECT
        return data

    def __write_by_type(self, data: Any) -> Any:
        """Write the data files of the variable's type and return the data as written."""
        if isinstance(data, Iterator):
            print(f'[WARNING] Output {self.uuid} is a {type(data).__name__}, which can be read '
                  'only once and is not stored: the next blocks receive its type name. Return '
                  'list(...) of it to pass its items on.')
        if isinstance(data, (set, frozenset)):
            # JSON stored a set as a list, which the next block then read as one output per
            # element (it received 1 for {1, 2, 3}). Pickled, it gets the set (Q0).
            self.variable_type = VariableType.CUSTOM_OBJECT
        if self.variable_type == VariableType.DATAFRAME:
            data = self.__write_dataframe_or_pickle(data)
        elif self.variable_type == VariableType.POLARS_DATAFRAME:
            self.__write_polars_dataframe(data)
        elif self.variable_type == VariableType.SPARK_DATAFRAME:
            self.__write_spark_parquet(data)
        elif self.variable_type == VariableType.GEO_DATAFRAME:
            self.__write_geo_dataframe(data)
        elif self.variable_type == VariableType.MATRIX_SPARSE:
            self.__write_matrix_sparse(data)
        elif self.variable_type == VariableType.SERIES_PANDAS:
            if not self.__write_series_pandas(data):
                self.__write_json(data)
        else:
            original = data
            try:
                if (
                    VariableType.DICTIONARY_COMPLEX == self.variable_type
                    or VariableType.LIST_COMPLEX == self.variable_type
                ):
                    data = self.__save_complex_object(data)
                else:
                    data = self.__should_save_object(data)

                self.__write_json(data)
            except ValueError as error:
                if 'not JSON serializable' not in str(error) or \
                        self.variable_type == VariableType.CUSTOM_OBJECT:
                    raise
                # A list of frames with Periods or bytes (a dynamic block's items), or a
                # dict holding such values, failed the block (Q0): pickled whole instead.
                data = self.__pickle_instead_of_json(original, error)
                self.__write_json(data)
        return data

    def __write_shared_files(self, data: Any) -> None:
        # Shared logic across most variable types
        if self.variable_type != VariableType.SPARK_DATAFRAME:
            # Not write json file in spark data directory to avoid read error
            self.write_metadata()

        self.__write_resource_usage()

        if self.variable_type in [
            VariableType.ITERABLE,
            VariableType.LIST_COMPLEX,
        ]:
            self.__write_dataframe_analysis(
                dict(
                    statistics=dict(
                        original_row_count=len(data),
                    ),
                )
            )

    async def write_data_async(self, data: Any) -> None:
        if self.__memory_manager_v2_enabled and False:
            with MemoryManager(
                scope_uuid=self.__scope_uuid(), process_uuid='variable.write_data_async'
            ):
                await self.__write_data_async(data)
        else:
            await self.__write_data_async(data)

    async def __write_data_async(self, data: Any) -> None:
        """
        Write variable data to the persistent storage.

        Args:
            data (Any): Variable data to be written to storage.

        Used by:
            VariableManager
        """
        if self.data_manager and self.data_manager.writeable(data):
            metadata = await self.data_manager.write_async(data)
            if metadata:
                self.__write_dataframe_analysis(
                    dict(
                        statistics=dict(
                            original_row_count=metadata.get('rows'),
                            original_column_count=metadata.get('columns'),
                        ),
                    )
                )
            self.resource_usage.update_attributes(
                directory=self.data_manager.resource_usage.directory,
                size=self.data_manager.resource_usage.size,
            )
        else:
            # A type read from an earlier output's metadata must not decide how a frame of
            # the other library is written; a block can switch between pandas and Polars.
            # A GeoDataFrame is a pandas DataFrame too; it was written as one, and came
            # back without its geometry type and coordinate reference system.
            if is_geo_dataframe(data):
                self.variable_type = VariableType.GEO_DATAFRAME
            elif isinstance(data, pd.DataFrame) and self.variable_type in (
                None,
                VariableType.POLARS_DATAFRAME,
                VariableType.GEO_DATAFRAME,
            ):
                self.variable_type = VariableType.DATAFRAME
            elif isinstance(data, (pl.DataFrame, pl.LazyFrame)) and self.variable_type in (
                None,
                VariableType.DATAFRAME,
                VariableType.CUSTOM_OBJECT,
            ):
                self.variable_type = VariableType.POLARS_DATAFRAME
            elif is_spark_dataframe(data):
                self.variable_type = VariableType.SPARK_DATAFRAME
            elif is_geo_dataframe(data):
                self.variable_type = VariableType.GEO_DATAFRAME

            if self.variable_type == VariableType.DATAFRAME_ANALYSIS:
                self.__write_dataframe_analysis(data)
                return

            if self.variable_type == VariableType.DATAFRAME:
                data = self.__write_dataframe_or_pickle(data)
            elif self.variable_type == VariableType.POLARS_DATAFRAME:
                self.__write_polars_dataframe(data)
            elif self.variable_type == VariableType.SPARK_DATAFRAME:
                self.__write_spark_parquet(data)
            elif self.variable_type == VariableType.GEO_DATAFRAME:
                self.__write_geo_dataframe(data)
            elif self.variable_type == VariableType.MATRIX_SPARSE:
                self.__write_matrix_sparse(data)
            elif self.variable_type == VariableType.SERIES_PANDAS:
                if not self.__write_series_pandas(data):
                    await self.__write_json_async(data)
            else:
                original = data
                try:
                    if (
                        VariableType.DICTIONARY_COMPLEX == self.variable_type
                        or VariableType.LIST_COMPLEX == self.variable_type
                    ):
                        data = await self.__save_complex_object_async(data)
                    else:
                        data = self.__should_save_object(data)
                    await self.__write_json_async(data)
                except ValueError as error:
                    if 'not JSON serializable' not in str(error) or \
                            self.variable_type == VariableType.CUSTOM_OBJECT:
                        raise
                    data = self.__pickle_instead_of_json(original, error)
                    await self.__write_json_async(data)

        if self.variable_type != VariableType.SPARK_DATAFRAME:
            # Not write json file in spark data directory to avoid read error
            self.write_metadata()

        self.__write_resource_usage()

        if (
            self.variable_type
            in [
                VariableType.DICTIONARY_COMPLEX,
                VariableType.ITERABLE,
                VariableType.LIST_COMPLEX,
            ]
            or is_basic_iterable(data)
        ) and hasattr(data, '__len__'):
            self.__write_dataframe_analysis(
                dict(
                    statistics=dict(
                        original_row_count=len(data),
                    ),
                )
            )

    def write_metadata(self) -> None:
        """
        Write metadata to the persistent storage.
        """
        metadata = dict(
            type=(
                self.variable_type.value
                if isinstance(self.variable_type, VariableType)
                else self.variable_type
            ),
        )

        if self.variable_types:
            metadata['types'] = [
                variable_type.value if isinstance(variable_type, VariableType) else variable_type
                for variable_type in self.variable_types
            ]

        self.storage.write_json_file(self.metadata_path, metadata)

    def items_count(self, include_parts: Optional[bool] = None) -> Optional[int]:
        if self.__memory_manager_v2_enabled:
            row_count = None
            if self.part_uuids is not None:
                if include_parts:
                    row_count = self.__parquet_num_rows(self.variable_path)
                else:
                    row_count = len(self.part_uuids)
            elif self.storage.path_exists(os.path.join(self.variable_path, 'statistics.json')):
                statistics = self.storage.read_json_file(
                    os.path.join(self.variable_path, 'statistics.json')
                )
                if statistics and isinstance(statistics, dict):
                    row_count = statistics.get('original_row_count')
            else:
                row_count = self.__parquet_num_rows(self.variable_path)

            if row_count is not None and isinstance(row_count, (float, int, str)):
                return int(row_count)

    def __write_resource_usage(self) -> None:
        if self.resource_usage:
            if isinstance(self.storage, LocalStorage):
                # Object storage needs no folder: os.makedirs made s3:/<bucket>/... folders
                # in the working directory for each block of each run (L-108).
                os.makedirs(self.variable_dir_path, exist_ok=True)
            self.storage.write_json_file(self.resource_usage_path(), self.resource_usage.to_dict())

    def __delete_dataframe_analysis(self) -> None:
        for k in DATAFRAME_ANALYSIS_KEYS:
            file_path = os.path.join(self.variable_path, f'{k}.json')
            if self.storage.path_exists(file_path):
                try:
                    self.storage.remove(file_path)
                except FileNotFoundError as err:
                    print(f'Error deleting file {file_path}: {err}')

    def __delete_json(self) -> None:
        old_file_path = os.path.join(self.variable_dir_path, f'{self.uuid}.json')
        if self.storage.path_exists(old_file_path):
            self.storage.remove(old_file_path)
        if self.storage.isdir(self.variable_path):
            self.storage.remove_dir(self.variable_path)

    def __delete_parquet(self) -> None:
        file_path = os.path.join(self.variable_path, DATAFRAME_PARQUET_FILE)

        if self.storage.path_exists(file_path):
            self.storage.remove(file_path)
            self.storage.remove_dir(self.variable_path)

    def __data_file_path(self) -> str:
        if self.variable_type in [
            VariableType.DATAFRAME,
            VariableType.POLARS_DATAFRAME,
            VariableType.SERIES_PANDAS,
            VariableType.SERIES_POLARS,
        ]:
            return os.path.join(self.variable_path, DATAFRAME_PARQUET_FILE)
        elif VariableType.GEO_DATAFRAME == self.variable_type:
            return os.path.join(self.variable_path, DATAFRAME_PARQUET_FILE)
        elif VariableType.MODEL_SKLEARN == self.variable_type:
            return os.path.join(self.variable_path, JOBLIB_FILE)
        elif VariableType.MODEL_XGBOOST == self.variable_type:
            return os.path.join(self.variable_path, UBJSON_MODEL_FILENAME)
        elif VariableType.CUSTOM_OBJECT == self.variable_type:
            return os.path.join(self.variable_path, JOBLIB_OBJECT_FILE)
        return os.path.join(self.variable_path, JSON_FILE)

    def __read_json(
        self,
        default_value: Dict = None,
        raise_exception: bool = False,
        sample: bool = False,
    ) -> Dict:
        if default_value is None:
            default_value = {}
        # For backward compatibility
        old_file_path = os.path.join(self.variable_dir_path, f'{self.uuid}.json')
        file_path = os.path.join(self.variable_path, JSON_FILE)
        sample_file_path = os.path.join(self.variable_path, JSON_SAMPLE_FILE)

        read_sample_success = False
        if sample and self.storage.path_exists(sample_file_path):
            try:
                data = self.storage.read_json_file(sample_file_path, default_value)
                read_sample_success = True
            except Exception:
                pass
        if not read_sample_success:
            if self.storage.path_exists(file_path):
                try:
                    data = self.storage.read_json_file(
                        file_path,
                        default_value=default_value,
                        raise_exception=raise_exception,
                    )
                except Exception as ex:
                    if raise_exception:
                        raise Exception(f'Failed to read json file: {file_path}') from ex
            else:
                try:
                    data = self.storage.read_json_file(
                        old_file_path,
                        default_value=default_value,
                        raise_exception=raise_exception,
                    )
                except Exception as ex:
                    if raise_exception:
                        raise Exception(f'Failed to read json file: {old_file_path}') from ex
        if sample:
            data = sample_output(data)[0]
        return data

    async def __read_json_async(self, default_value: Dict = None, sample: bool = False) -> Dict:
        if default_value is None:
            default_value = {}
        # For backward compatibility
        old_file_path = os.path.join(self.variable_dir_path, f'{self.uuid}.json')
        file_path = os.path.join(self.variable_path, JSON_FILE)
        sample_file_path = os.path.join(self.variable_path, JSON_SAMPLE_FILE)

        read_sample_success = False
        if sample and self.storage.path_exists(sample_file_path):
            try:
                data = await self.storage.read_json_file_async(sample_file_path, default_value)
                read_sample_success = True
            except Exception:
                pass
        if not read_sample_success:
            if self.storage.path_exists(file_path):
                data = await self.storage.read_json_file_async(file_path, default_value)
            else:
                data = await self.storage.read_json_file_async(old_file_path, default_value)
        if sample:
            data = sample_output(data)[0]
        return data

    def __write_json(self, data) -> Any:
        if not self.storage.isdir(self.variable_path):
            self.storage.makedirs(self.variable_path, exist_ok=True)

        file_path = os.path.join(self.variable_path, JSON_FILE)
        sample_file_path = os.path.join(self.variable_path, JSON_SAMPLE_FILE)
        self.storage.write_json_file(file_path, data)
        self.storage.write_json_file(sample_file_path, sample_output(data)[0])

        self.resource_usage.update_attributes(
            size=size_of_path(self.variable_path),
            path=file_path,
        )

        return data

    async def __write_json_async(self, data) -> None:
        if not self.storage.isdir(self.variable_path):
            self.storage.makedirs(self.variable_path, exist_ok=True)

        file_path = os.path.join(self.variable_path, JSON_FILE)
        sample_file_path = os.path.join(self.variable_path, JSON_SAMPLE_FILE)

        self.resource_usage.update_attributes(
            size=size_of_path(self.variable_path),
            path=file_path,
        )

        try:
            await self.storage.write_json_file_async(file_path, data)
            await self.storage.write_json_file_async(sample_file_path, sample_output(data)[0])
        except Exception:
            traceback.print_exc()

    def __read_geo_dataframe(self, sample: bool = False, sample_count: Optional[int] = None):
        """A GeoDataFrame stored as GeoParquet, with its geometry and coordinate system."""
        import geopandas as gpd

        file_path = os.path.join(self.variable_path, DATAFRAME_PARQUET_FILE)
        sample_file_path = os.path.join(self.variable_path, DATAFRAME_PARQUET_SAMPLE_FILE)
        if sample and self.storage.path_exists(sample_file_path):
            file_path = sample_file_path
        if not self.storage.path_exists(file_path):
            return gpd.GeoDataFrame()
        df = gpd.read_parquet(io.BytesIO(self.storage.read_bytes(file_path)))
        if sample and sample_count:
            df = df.iloc[:sample_count]
        return df

    def __read_parquet(
        self,
        sample: bool = False,
        sample_count: Optional[int] = None,
        raise_exception: bool = False,
    ) -> pd.DataFrame:
        file_path = os.path.join(self.variable_path, DATAFRAME_PARQUET_FILE)
        sample_file_path = os.path.join(self.variable_path, DATAFRAME_PARQUET_SAMPLE_FILE)

        column_types_raw = None
        column_types = {}
        column_types_filename = os.path.join(self.variable_path, DATAFRAME_COLUMN_TYPES_FILE)
        if self.storage.path_exists(column_types_filename):
            column_types_raw = self.storage.read_json_file(column_types_filename)
            if isinstance(column_types_raw, list):
                for col_data in column_types_raw:
                    column_types.update(col_data['column_types'])
            else:
                # A single Series is stored as a frame, with a dict of column types.
                column_types = column_types_raw or {}
        arrow_columns = [
            column
            for column, column_type in column_types.items()
            if isinstance(column_type, str) and column_type.endswith('[pyarrow]')
        ]

        read_sample_success = False
        if sample:
            try:
                df = self.storage.read_parquet(sample_file_path, arrow_columns=arrow_columns)
                read_sample_success = True
            except Exception as ex:
                if raise_exception:
                    raise Exception(f'Failed to read parquet file: {sample_file_path}') from ex
                else:
                    traceback.print_exc()
        if not read_sample_success:
            try:
                df = self.storage.read_parquet(file_path, arrow_columns=arrow_columns)
            except Exception as ex:
                if raise_exception:
                    raise Exception(f'Failed to read parquet file: {file_path}') from ex
                else:
                    traceback.print_exc()
                df = pd.DataFrame()
        if sample:
            sample_count = sample_count or DATAFRAME_SAMPLE_COUNT
            if df.shape[0] > sample_count:
                df = df.iloc[:sample_count]

        if column_types_raw is not None:
            # ddf = dask_from_pandas(df)
            if should_deserialize_pandas(column_types):
                df = deserialize_columns(df, column_types)
            df = cast_column_types(df, column_types)
            df = restore_column_dtypes(df, column_types)
        pandas_metadata = {}
        metadata_path = os.path.join(self.variable_path, DATAFRAME_PANDAS_METADATA_FILE)
        if self.storage.path_exists(metadata_path):
            pandas_metadata = self.storage.read_json_file(metadata_path) or {}
        if pandas_metadata.get('categories'):
            df = restore_categories(df, pandas_metadata['categories'])
        if pandas_metadata.get('column_labels') and len(df.columns):
            labels = decode_column_labels(pandas_metadata['column_labels'], len(df.columns))
            if labels is not None:
                df.columns = labels

        if self.variable_type == VariableType.SERIES_PANDAS:
            if column_types_raw and isinstance(column_types_raw, list):
                series_list = []

                for col_data in column_types_raw:
                    column_mapping = col_data.get('column_mapping')
                    col_types = col_data.get('column_types') or {}
                    index_column = col_data.get('index_column')
                    if index_column and index_column not in df.columns:
                        # Sample files keep only the first DATAFRAME_SAMPLE_MAX_COLUMNS.
                        continue
                    if index_column:
                        length = col_data.get('length', len(df))
                        # pd.Index takes the name of a Series when name is None.
                        index = pd.Index(
                            restore_padded_dtype(
                                df[index_column].iloc[:length], col_types.get(index_column),
                            ),
                        ).rename(col_data.get('index_name'))
                    else:
                        index = col_data.get('index')
                        length = len(index)

                    for col_idx, col in column_mapping.items():
                        if col_idx not in df.columns:
                            continue
                        series = restore_padded_dtype(
                            df[col_idx].iloc[:length], col_types.get(col_idx),
                        )
                        if len(index) == len(series):
                            # set_axis returns a new Series.
                            series = series.set_axis(index)
                        series_list.append(series.rename(col))

                return series_list
            else:
                df = df.iloc[:, 0]
                if pandas_metadata.get('unnamed_series'):
                    df = df.rename(None)

        return df

    def __read_matrix_sparse(
        self,
        json_dict: Union[Dict, List[Dict], Tuple[Dict]],
        sample: bool = False,
        sample_count: Optional[int] = None,
    ) -> scipy.sparse._csr.csr_matrix:
        if isinstance(json_dict, list) or isinstance(json_dict, Tuple):
            return [self.__deserialize_matrix_sparse(d, sample, sample_count) for d in json_dict]

        return self.__deserialize_matrix_sparse(json_dict, sample, sample_count)

    def __deserialize_matrix_sparse(
        self,
        json_dict: Dict,
        sample: bool = False,
        sample_count: Optional[int] = None,
    ) -> scipy.sparse._csr.csr_matrix:
        csr_matrix = deserialize_matrix(json_dict)
        if sample:
            return csr_matrix[:sample_count, :DATAFRAME_SAMPLE_MAX_COLUMNS]

        return csr_matrix

    def __read_polars_parquet(
        self,
        sample: bool = False,
        sample_count: Optional[int] = None,
        raise_exception: bool = False,
    ) -> pl.DataFrame:
        file_path = os.path.join(self.variable_path, DATAFRAME_PARQUET_FILE)
        sample_file_path = os.path.join(self.variable_path, DATAFRAME_PARQUET_SAMPLE_FILE)

        lazy = not sample and self.storage.path_exists(
            os.path.join(self.variable_path, DATAFRAME_POLARS_LAZY_FILE),
        )
        location = self.storage.polars_location(file_path) if lazy else None
        if location is not None:
            # The output was a LazyFrame: scanning lets the next block's query read only
            # the columns and rows it needs, from local files and from S3.
            uri, storage_options = location
            if storage_options is None and isinstance(self.storage, LocalStorage):
                # Known to be this file: a block that returns it unchanged links it.
                return table_files.scan(uri)
            return pl.scan_parquet(uri, storage_options=storage_options)

        read_sample_success = False
        if sample:
            try:
                df = self.storage.read_polars_parquet(sample_file_path)
                read_sample_success = True
            except Exception as ex:
                if raise_exception:
                    raise Exception(f'Failed to read parquet file: {sample_file_path}') from ex
                else:
                    traceback.print_exc()
        if not read_sample_success:
            try:
                df = self.storage.read_polars_parquet(file_path)
            except Exception as ex:
                if raise_exception:
                    raise Exception(f'Failed to read parquet file: {file_path}') from ex
                else:
                    traceback.print_exc()
                df = pl.DataFrame()
        if sample:
            sample_count = sample_count or DATAFRAME_SAMPLE_COUNT
            if df.shape[0] > sample_count:
                df = df.head(sample_count)

        # Parquet keeps every Polars type. A data_column_types.json file next to a Polars
        # output is left from an earlier pandas output of the same block, and casting with
        # it turned floats into integers.
        if lazy:
            return df.lazy()
        return df

    def __read_spark_parquet(
        self, sample: bool = False, sample_count: Optional[int] = None, spark=None
    ):
        if spark is None:
            return None
        df = (
            spark.read.format('parquet')
            .option('header', 'true')
            .option('inferSchema', 'true')
            .option('delimiter', ',')
            .load(self.variable_path)
        )
        if sample and sample_count:
            df = df.limit(sample_count)
        return df

    def __write_geo_dataframe(self, data) -> None:
        """
        GeoParquet, which keeps the geometry, the coordinate reference system and every
        column with its name and type, on local and remote storage. It was a shapefile on
        local disk, which cuts column names to 10 characters and loses types.
        """
        self.storage.makedirs(self.variable_path, exist_ok=True)
        self.storage.write_parquet(data, os.path.join(self.variable_path, DATAFRAME_PARQUET_FILE))
        self.storage.write_parquet(
            data.iloc[:DATAFRAME_SAMPLE_COUNT],
            os.path.join(self.variable_path, DATAFRAME_PARQUET_SAMPLE_FILE),
        )
        self.__write_dataframe_analysis(dict(statistics=dict(
            original_row_count=len(data),
            original_column_count=len(data.columns),
        )))

    def __get_column_types(self, data: pd.DataFrame) -> Tuple[Dict, pd.DataFrame, Dict]:
        column_types = {}
        categories = {}
        # Columns are replaced on this frame and never modified in place, so a shallow copy
        # leaves data unchanged under copy-on-write.
        df_output = data.copy(deep=False)
        if df_output.columns.duplicated().any():
            duplicated = df_output.columns[df_output.columns.duplicated()].tolist()
            raise Exception(
            f'The output has two columns named "{duplicated[0]}", which it cannot be stored '
            'with. Rename one before returning it, or keep the first of each name with '
            'df = df.loc[:, ~df.columns.duplicated()].'
        )
        # Parquet needs string column names. Column types are keyed by those names, and the
        # original labels are restored on read from DATAFRAME_PANDAS_METADATA_FILE.
        df_output.columns = [str(c) for c in df_output.columns]
        if df_output.columns.duplicated().any():
            raise Exception(
                'Column names must stay distinct as text, which Parquet requires: '
                f'{data.columns.tolist()}',
            )
        # Clean up data types since parquet doesn't support mixed data types
        for c in df_output.columns:
            df_col = df_output[c]
            if type(df_col) is pd.DataFrame:
                raise Exception(f'Please do not use duplicate column name: "{c}"')
            c_dtype = df_col.dtype
            if stores_category_codes(c_dtype):
                df_output[c] = pd.Series(df_col.cat.codes, index=df_col.index)
                column_types[c] = CATEGORY_CODES_COLUMN_TYPE
                categories[c] = encode_categories(c_dtype)
            elif not pd.api.types.is_object_dtype(c_dtype):
                column_types[c] = str(c_dtype)
                if restorable_dtype(c_dtype):
                    if isinstance(c_dtype, pd.SparseDtype):
                        df_output[c] = df_col.sparse.to_dense()
                    elif c_dtype.kind == 'c':
                        df_output[c] = df_col.astype(object)
            else:
                present = [v for v in df_col.tolist() if v is not None and v is not pd.NA]
                if present and all(isinstance(v, (float, np.floating)) for v in present) and any(
                    v != v for v in present
                ):
                    # Parquet stores NaN and NULL as one null in a float column.
                    column_types[c] = FLOAT_COLUMN_TYPE
                    continue
                series_non_null = df_col.dropna()
                if len(series_non_null) > 0:
                    sample_element = series_non_null.iloc[0]
                    coltype = type(sample_element)
                    if all(isinstance(v, decimal.Decimal) for v in series_non_null):
                        # Arrow needs one precision for a decimal column, at most 76 digits,
                        # so a wide range of values fails to write. The values go to Parquet
                        # as their exact text and come back as Decimal.
                        column_types[c] = DECIMAL_COLUMN_TYPE
                        continue
                    if all(
                        isinstance(v, datetime.time) and v.tzinfo is not None
                        for v in series_non_null
                    ):
                        # Parquet times have no time zone, so the offset would be dropped.
                        column_types[c] = TIMETZ_COLUMN_TYPE
                        continue
                    if all(isinstance(v, (bytes, bytearray, memoryview)) for v in series_non_null):
                        # astype(bytes) makes fixed width numpy bytes, which drop trailing
                        # zero bytes. Parquet stores the bytes objects as binary.
                        df_output[c] = df_col.map(
                            lambda v: bytes(v) if isinstance(v, (bytearray, memoryview)) else v,
                        )
                        column_types[c] = bytes.__name__
                        continue
                    values = series_non_null.tolist()
                    if all(type(v) is datetime.datetime for v in values) and len(
                        {str(v.tzinfo) for v in values}
                    ) > 1:
                        # Arrow holds one time zone per column: times of other zones were
                        # read back in the first one's, at other wall-clock times.
                        column_types[c] = OBJECT_JSON_COLUMN_TYPE
                        continue
                    if all(isinstance(v, uuid.UUID) for v in values):
                        column_types[c] = UUID_COLUMN_TYPE
                        continue
                    collection = type(values[0]).__name__
                    if collection in COLLECTION_COLUMN_TYPES and all(
                        type(v) is COLLECTION_COLUMN_TYPES[collection] for v in values
                    ):
                        # Parquet would return the values as numpy arrays.
                        column_types[c] = collection
                        continue
                    if needs_object_json(values):
                        # Casting to the type of the first value turned 2.5 into 2 in a
                        # column of ints and floats.
                        column_types[c] = OBJECT_JSON_COLUMN_TYPE
                        continue
                    scalars = object_scalars(df_col, series_non_null)
                    if scalars is not None:
                        df_output[c] = scalars
                        column_types[c] = OBJECT_SCALARS_COLUMN_TYPE
                        continue
                    coltype_inferred = pd.api.types.infer_dtype(series_non_null)
                    if pd.api.types.is_object_dtype(series_non_null.dtype):
                        if coltype.__name__ in STRING_SERIALIZABLE_COLUMN_TYPES:
                            cast_coltype = str
                        # If the column is a "primitive" type, i.e. int/bool/etc and there is
                        # a mix of types in the column, cast to string
                        elif (
                            not hasattr(sample_element, '__dict__')
                            and coltype_inferred in AMBIGUOUS_COLUMN_TYPES
                        ):
                            cast_coltype = str
                        else:
                            cast_coltype = coltype
                        try:
                            df_output[c] = series_non_null.astype(cast_coltype)
                            coltype = str
                        except Exception:
                            # Fall back to convert to string
                            # df_output[c] = series_non_null.astype(str)
                            pass

                    col_not_numpy_type = coltype.__module__ != np.__name__
                    col_is_numpy_array_type = coltype.__name__ == np.ndarray.__name__
                    if col_not_numpy_type or col_is_numpy_array_type:
                        column_types[c] = coltype.__name__
                    else:
                        column_types[c] = type(series_non_null.iloc[0].item()).__name__
        return column_types, df_output, categories

    def __write_parquet(
        self,
        data: Union[pd.DataFrame, List[pd.Series]],
        unnamed_series: bool = False,
    ) -> None:
        column_types_to_test = {}

        is_series_list = (
            (isinstance(data, list) or isinstance(data, tuple))
            and len(data) >= 1
            and isinstance(data[0], pd.Series)
        )

        pandas_metadata = {}
        if is_series_list:
            frames = []
            column_types = []
            categories = {}
            for idx, series in enumerate(data):
                col_idx = f'{series.name}_{idx}'
                # Series are stored side by side by position. Aligning them on their index
                # labels mixed up rows of Series with different indexes.
                df_series = pd.DataFrame({col_idx: series.reset_index(drop=True)})
                entry = dict(column_mapping={col_idx: series.name}, length=len(series))
                if isinstance(series.index, pd.MultiIndex):
                    entry['index'] = series.index.to_list()
                else:
                    index_column = f'{col_idx}__index'
                    df_series[index_column] = pd.Series(series.index).reset_index(drop=True)
                    entry['index_column'] = index_column
                    entry['index_name'] = series.index.name
                col_types, df_series, col_categories = self.__get_column_types(df_series)
                categories.update(col_categories)
                entry['column_types'] = col_types
                column_types.append(entry)
                column_types_to_test.update(col_types)
                frames.append(df_series)
            length = max(len(frame) for frame in frames)
            df_output = pd.concat(
                [frame if len(frame) == length else pad_safe(frame) for frame in frames],
                axis=1,
            )
        else:
            column_types, df_output, categories = self.__get_column_types(data)
            column_types_to_test.update(column_types)
            column_labels = encode_column_labels(data.columns)
            if column_labels:
                pandas_metadata['column_labels'] = column_labels
        if categories:
            pandas_metadata['categories'] = categories
        if unnamed_series:
            pandas_metadata['unnamed_series'] = True

        self.storage.makedirs(self.variable_path, exist_ok=True)
        self.storage.write_json_file(
            os.path.join(self.variable_path, DATAFRAME_COLUMN_TYPES_FILE),
            column_types,
        )
        metadata_path = os.path.join(self.variable_path, DATAFRAME_PANDAS_METADATA_FILE)
        if pandas_metadata:
            self.storage.write_json_file(metadata_path, pandas_metadata)
        elif self.storage.path_exists(metadata_path):
            self.storage.remove(metadata_path)

        if should_serialize_pandas(column_types_to_test):
            # Polars turned dict columns into structs, which adds every other row's keys to
            # each value, so JSON-like columns are serialized as text.
            df_output_serialized = serialize_columns(df_output, column_types_to_test)
        else:
            df_output_serialized = df_output

        df_output_serialized.columns = [str(col) for col in df_output_serialized.columns]
        self.storage.write_parquet(
            df_output_serialized,
            os.path.join(self.variable_path, DATAFRAME_PARQUET_FILE),
        )

        try:
            df_sample_output = df_output_serialized.iloc[
                :DATAFRAME_SAMPLE_COUNT,
                :DATAFRAME_SAMPLE_MAX_COLUMNS,
            ]

            self.storage.write_parquet(
                df_sample_output,
                os.path.join(self.variable_path, DATAFRAME_PARQUET_SAMPLE_FILE),
            )
        except Exception as err:
            print(f'Sample output error: {err}.')
            traceback.print_exc()

        try:
            n_rows, n_cols = df_output_serialized.shape
            self.__write_dataframe_analysis(
                dict(
                    statistics=dict(
                        original_row_count=n_rows,
                        original_column_count=n_cols,
                    ),
                )
            )
        except Exception as err:
            print(f'Writing DataFrame analysis failed during writing parquet: {err}.')
            traceback.print_exc()

    def __write_polars_dataframe(self, data: Union[pl.DataFrame, pl.LazyFrame]) -> None:
        self.storage.makedirs(self.variable_path, exist_ok=True)
        for filename in (
            DATAFRAME_COLUMN_TYPES_FILE,
            DATAFRAME_PANDAS_METADATA_FILE,
            DATAFRAME_POLARS_LAZY_FILE,
        ):
            stale = os.path.join(self.variable_path, filename)
            if self.storage.path_exists(stale):
                self.storage.remove(stale)

        file_path = os.path.join(self.variable_path, DATAFRAME_PARQUET_FILE)
        lazy = isinstance(data, pl.LazyFrame)
        if lazy:
            source = table_files.file_of(data)
            eager = table_files.is_eager(data)
            # A LazyFrame used to be pickled as its query plan, so the next block ran the
            # plan again against whatever the sources held then. It is computed once and
            # streamed to Parquet; the next block scans that file.
            location = self.storage.polars_location(file_path)
            if location is not None:
                uri, storage_options = location
                if source is not None and isinstance(self.storage, LocalStorage):
                    table_files.link(source.path, uri)
                else:
                    data.sink_parquet(uri, storage_options=storage_options)
                # The sample comes from the file: running the plan again would read the
                # sources twice, and plans without a fixed row order give other rows.
                written = pl.scan_parquet(uri, storage_options=storage_options)
                sample = written.head(DATAFRAME_SAMPLE_COUNT).collect()
                schema = written.collect_schema()
                rows = written.select(pl.len()).collect().item()
            else:
                data = data.collect()
                self.storage.write_polars_dataframe(data, file_path)
                sample = data.head(DATAFRAME_SAMPLE_COUNT)
                schema, rows = data.schema, data.height
            if not eager:
                self.storage.write_json_file(
                    os.path.join(self.variable_path, DATAFRAME_POLARS_LAZY_FILE),
                    dict(lazy=True),
                )
            try:
                self.__write_dataframe_analysis(
                    dict(
                        statistics=dict(
                            original_row_count=rows,
                            original_column_count=len(schema),
                        ),
                    ),
                )
            except Exception as err:
                print(f'Writing DataFrame analysis failed during writing parquet: {err}.')
        else:
            self.storage.write_polars_dataframe(data, file_path)
            sample = data.head(DATAFRAME_SAMPLE_COUNT)

        try:
            sample_columns = sample.columns[:DATAFRAME_SAMPLE_MAX_COLUMNS]
            self.storage.write_polars_dataframe(
                sample.select(sample_columns),
                os.path.join(self.variable_path, DATAFRAME_PARQUET_SAMPLE_FILE),
            )
        except Exception as err:
            print(f'Sample output error: {err}.')
            traceback.print_exc()

    def __write_spark_parquet(self, data) -> None:
        (data.write.option('header', 'True').mode('overwrite').parquet(self.variable_path))

    def __read_dataframe_analysis(
        self,
        dataframe_analysis_keys: Optional[List[str]] = None,
        index: Optional[int] = None,
    ) -> Dict[str, Dict]:
        """
        Read the following files
        1. metadata.json
        2. statistics.json
        3. insights.json
        4. suggestions.json
        """
        base_path = os.path.join(self.variable_path, str(index) if index is not None else '')
        if not self.storage.path_exists(base_path):
            return dict()
        result = dict()
        for k in DATAFRAME_ANALYSIS_KEYS:
            if dataframe_analysis_keys is not None and k not in dataframe_analysis_keys:
                continue
            result[k] = self.storage.read_json_file(os.path.join(base_path, f'{k}.json'))
        return result

    async def __read_dataframe_analysis_async(
        self,
        dataframe_analysis_keys: List[str] = None,
    ) -> Dict[str, Dict]:
        """
        Read the following files
        1. metadata.json
        2. statistics.json
        3. insights.json
        4. suggestions.json
        """
        if not self.storage.path_exists(self.variable_path):
            return dict()
        result = dict()
        for k in DATAFRAME_ANALYSIS_KEYS:
            if dataframe_analysis_keys is not None and k not in dataframe_analysis_keys:
                continue
            result[k] = await self.storage.read_json_file_async(
                os.path.join(self.variable_path, f'{k}.json')
            )
        return result

    def __write_dataframe_analysis(self, data: Dict[str, Dict]) -> None:
        """
        Write the following files
        1. metadata.json
        2. statistics.json
        3. insights.json
        4. suggestions.json
        """
        self.storage.makedirs(self.variable_path, exist_ok=True)
        for k in DATAFRAME_ANALYSIS_KEYS:
            self.storage.write_json_file(
                os.path.join(self.variable_path, f'{k}.json'), data.get(k)
            )

    def __write_series_pandas(self, data: Union[List[pd.Series], pd.Series]) -> bool:
        var_type, basic_iterable = infer_variable_type(data)
        if VariableType.SERIES_PANDAS == var_type:
            if basic_iterable:
                self.__write_parquet(data)
            else:
                self.__write_parquet(data.to_frame(), unnamed_series=data.name is None)

            row_count = None

            if isinstance(data, pd.Series):
                row_count = data.shape[0]
            elif is_iterable(data) and len(data) >= 1 and isinstance(data[0], pd.Series):
                row_count = sum([s.shape[0] for s in data])

            if row_count is not None:
                self.__write_dataframe_analysis(
                    dict(
                        statistics=dict(
                            original_row_count=row_count,
                            original_column_count=1,
                        ),
                    )
                )

            return True

        return False

    def __write_matrix_sparse(
        self,
        csr_matrix: Union[scipy.sparse._csr.csr_matrix, List[scipy.sparse._csr.csr_matrix]],
    ) -> None:
        if not self.storage.isdir(self.variable_path):
            self.storage.makedirs(self.variable_path, exist_ok=True)

        if isinstance(csr_matrix, list) or isinstance(csr_matrix, tuple):
            arr1 = []
            arr2 = []
            for matrix in csr_matrix:
                m_1, m_2 = self.__serialize_matrix_sparse(matrix)
                arr1.append(m_1)
                arr2.append(m_2)
            data = arr1
            data_sample = arr2
        else:
            data, data_sample = self.__serialize_matrix_sparse(csr_matrix)

        sample_file_path = os.path.join(self.variable_path, JSON_SAMPLE_FILE)
        self.storage.write_json_file(sample_file_path, data_sample)

        file_path = os.path.join(self.variable_path, JSON_FILE)
        self.storage.write_json_file(file_path, data)

        if isinstance(csr_matrix, scipy.sparse._csr.csr_matrix):
            self.__write_dataframe_analysis(
                dict(
                    statistics=dict(
                        original_row_count=csr_matrix.shape[0],
                        original_column_count=csr_matrix.shape[1],
                    ),
                )
            )

    def __serialize_matrix_sparse(
        self, csr_matrix: scipy.sparse._csr.csr_matrix
    ) -> Tuple[Dict, Dict]:
        sample = csr_matrix[:DATAFRAME_SAMPLE_COUNT, :DATAFRAME_SAMPLE_MAX_COLUMNS]
        data_sample = serialize_matrix(sample)
        data = serialize_matrix(csr_matrix)

        return data, data_sample

    def __parquet_num_rows(self, path: str) -> Optional[int]:
        if self.data_manager and self.data_manager.readable():
            metadata = read_metadata(path)
            row_count = metadata.get('num_rows')
            if row_count is not None and isinstance(row_count, (float, int, str)):
                return int(row_count)

    def __scope_uuid(self) -> str:
        path_parts = [self.block_dir_name or '']
        try:
            path_parts.insert(
                0, str(Path(self.pipeline_path).relative_to(Path(self.variables_dir)))
            )
        except ValueError:
            pass

        return os.path.join(*path_parts)

    def __is_part_readable(self, part_uuid: Optional[Union[int, str]] = None) -> bool:
        if part_uuid is not None:
            part_uuid = str(part_uuid) if not isinstance(part_uuid, str) else part_uuid

        return (
            self.part_uuids is not None
            and len(self.part_uuids) >= 1
            and (part_uuid is None or part_uuid in self.part_uuids)
        )

    def __is_parquet_readable(self, path: Optional[str] = None) -> bool:
        from mage_ai.settings.server import (
            MEMORY_MANAGER_PANDAS_V2,
            MEMORY_MANAGER_POLARS_V2,
        )

        if MEMORY_MANAGER_PANDAS_V2 or MEMORY_MANAGER_POLARS_V2:
            row_count = self.__parquet_num_rows(path or self.variable_path)
            return row_count is not None and row_count >= 1
        return False

    @property
    def __memory_manager_v2_enabled(self):
        from mage_ai.settings.server import MEMORY_MANAGER_V2

        return MEMORY_MANAGER_V2
