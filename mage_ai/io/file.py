import os
import uuid
from typing import List, Union

import pandas as pd
import polars as pl
from pandas import DataFrame

from mage_ai.io.base import BaseFile, FileFormat, compression_of
from mage_ai.shared.utils import files_in_path


class FileIO(BaseFile):
    """
    Handles data transfer between the filesystem and the Mage app.
    """

    def load(
        self,
        filepath: Union[str, os.PathLike] = None,
        format: Union[FileFormat, str, None] = None,
        file_directories: List[str] = None,
        **kwargs,
    ) -> DataFrame:
        """
        Loads the data frame from the filepath specified.

        Args:
            filepath (os.PathLike): Filepath to load data frame from.
            format (Union[FileFormat, str], Optional): Format of the file to load data frame from.
            Defaults to None, in which case the format is inferred.

        Returns:
            DataFrame: Data frame object loaded from the specified data frame.
        """

        with self.printer.print_msg(f'Loading data frame from \'{filepath}\''):
            if not file_directories:
                if format is None:
                    format = self._get_file_format(filepath)

                return self._read(
                    filepath, format, compressed=compression_of(filepath), **kwargs)

            # Each file is read in its own format unless one is given; it reused the first
            # file's (upstream #6160). Hidden and _-prefixed files, such as _SUCCESS and
            # .crc files next to Spark output, are skipped, as Arrow datasets skip them.
            file_paths = sorted(
                fp
                for file_directory in file_directories
                for fp in files_in_path(file_directory)
                if not os.path.basename(fp).startswith(('.', '_'))
            )
            if not file_paths:
                raise FileNotFoundError(
                    f'No data files in {", ".join(map(str, file_directories))}.'
                )

            dfs = []
            for fp in file_paths:
                try:
                    file_format = format or self._get_file_format(fp)
                except ValueError as error:
                    raise ValueError(
                        f'{fp}: {error}. Pass format= to read every file in one format.'
                    ) from error
                dfs.append(self._read(
                    fp, file_format, compressed=compression_of(fp), **kwargs))

            if all(isinstance(df, pl.DataFrame) for df in dfs):
                return pl.concat(dfs, how='diagonal_relaxed')
            return pd.concat(dfs, axis=0, ignore_index=True)

    def export(
        self,
        df: DataFrame,
        filepath: Union[str, os.PathLike],
        format: Union[FileFormat, str, None] = None,
        **kwargs,
    ) -> None:
        """
        Exports the input dataframe to the file specified.

        Args:
            df (DataFrame): Data frame to export.
            filepath (os.PathLike): Filepath to export data frame to.
            format (Union[FileFormat, str], Optional): Format of the file to export data frame to.
            Defaults to None, in which case the format is inferred.
        """
        if format is None:
            format = self._get_file_format(filepath)
        with self.printer.print_msg(f'Exporting data frame to \'{filepath}\''):
            # Written beside the file, then moved into place in one step: a reader never sees
            # half a file, and a write that fails leaves the old file as it was (I-1078).
            # The temporary name ends with the real one, so compression is still inferred
            # from the suffix (out.csv.gz), and HDF5 keeps the key from the real name.
            path = os.fspath(filepath)
            folder, name = os.path.split(os.path.abspath(path))
            # The folder is made when missing, as R's write_file and Rust's Storage make it:
            # a first write to output/day=2026-01-31/orders.parquet failed with "Cannot save
            # file into a non-existent directory".
            os.makedirs(folder, exist_ok=True)
            temporary = os.path.join(folder, f'.tmp-{uuid.uuid4().hex}-{name}')
            if format == FileFormat.HDF5:
                kwargs.setdefault('key', os.path.splitext(name)[0])
            try:
                self._write(df, format, temporary, compressed=compression_of(path), **kwargs)
                os.replace(temporary, path)
            finally:
                if os.path.exists(temporary):
                    os.remove(temporary)

    def exists(
        self,
        filepath: Union[os.PathLike, str],
    ) -> bool:
        return os.path.exists(filepath)
