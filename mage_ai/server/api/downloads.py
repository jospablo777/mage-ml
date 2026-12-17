import json
import os
import tempfile
import zipfile

import jwt
from tornado import gen, iostream

from mage_ai.api.utils import authenticate_client_and_token, has_at_least_viewer_role
from mage_ai.data_preparation.models.pipeline import Pipeline
from mage_ai.data_preparation.models.variable import VariableType
from mage_ai.orchestration.constants import Entity
from mage_ai.orchestration.db.models.oauth import Oauth2Application
from mage_ai.orchestration.db.models.schedules import PipelineRun
from mage_ai.server.api.base import BaseHandler
from mage_ai.settings import JWT_DOWNLOAD_SECRET, REQUIRE_USER_AUTHENTICATION
from mage_ai.settings.repo import get_repo_path


class ApiDownloadHandler(BaseHandler):
    def refuse(self, code: int, message: str) -> None:
        self.clear_header('Content-Disposition')
        self.set_status(code)
        self.set_header('Content-Type', 'application/json')
        self.finish(json.dumps(dict(error=dict(code=code, message=message))))

    async def get(self, pipeline_uuid, block_uuid, **kwargs):
        self.set_header('Content-Type', 'text/csv')
        self.set_header('Content-Disposition', 'attachment; filename=' + f'{block_uuid}.csv')

        api_key = self.get_argument('api_key', None, True)
        token = self.get_argument('token', None, True)
        user = None
        if REQUIRE_USER_AUTHENTICATION:
            authenticated = False
            if api_key and token:
                oauth_client = Oauth2Application.query.filter(
                    Oauth2Application.client_id == api_key,
                ).first()
                if oauth_client:
                    oauth_token, valid = authenticate_client_and_token(oauth_client.id, token)
                    authenticated = valid and \
                        oauth_token and \
                        oauth_token.user
                    if authenticated:
                        user = oauth_token.user
            elif not token:
                # The pages cannot read the HttpOnly session cookie to send its token (I-25).
                from mage_ai.api.middleware import user_from_cookie

                user = user_from_cookie(self.request.headers.get('Cookie', ''))
                authenticated = user is not None
            if not authenticated:
                return self.refuse(401, 'Sign in to download block output.')
            # A signed-in user with no access to the pipeline (no role, or kept out of it by
            # a permission) downloaded its outputs.
            if not has_at_least_viewer_role(user, Entity.PIPELINE, pipeline_uuid):
                return self.refuse(403, 'You may not read this pipeline\'s outputs.')

        repo_path = get_repo_path(user=user)

        # A pipeline, block or run that is not there answered 500 with the traceback, and
        # the pipeline's error named the server's repository path.
        from mage_ai.data_preparation.models.errors import PipelineNotFoundError

        try:
            pipeline = Pipeline.get(pipeline_uuid, repo_path=repo_path)
        except PipelineNotFoundError:
            return self.refuse(404, f'Pipeline {pipeline_uuid} does not exist.')
        block = pipeline.get_block(block_uuid)
        if block is None:
            return self.refuse(
                404, f'Block {block_uuid} does not exist in pipeline {pipeline_uuid}.',
            )
        pipeline_run_id = self.get_argument('pipeline_run_id', None)
        execution_partition = None
        if pipeline_run_id is not None:
            pipeline_run = None
            if str(pipeline_run_id).isdigit():
                pipeline_run = PipelineRun.get_by_id(int(pipeline_run_id))
            # A run of another pipeline has no outputs of this one.
            if pipeline_run is None or pipeline_run.pipeline_uuid != pipeline.uuid:
                return self.refuse(
                    404, f'Pipeline {pipeline_uuid} has no run {pipeline_run_id}.',
                )
            execution_partition = pipeline_run.execution_partition

        tables = block.get_outputs(
            execution_partition=execution_partition,
            include_print_outputs=False,
            csv_lines_only=True,
            sample=False,
            variable_type=VariableType.DATAFRAME,
        )
        from mage_ai.api.errors import ApiError
        from mage_ai.data_preparation import column_tags

        try:
            masked = column_tags.masked_for_request(repo_path, pipeline_uuid, block.uuid, user)
        except ApiError as error:
            return self.refuse(400, error.message)
        tables = column_tags.mask_outputs(tables, masked)
        for data in tables:
            table = data.get('table', [])
            line_count = len(table)
            for line in range(0, line_count):
                is_last_line = line == line_count - 1
                try:
                    csv_line = table[line] if is_last_line else table[line] + '\n'
                    self.write(csv_line.encode('UTF-8'))
                except iostream.StreamClosedError:
                    break
                if line % 5000 == 0 or is_last_line:
                    await self.flush()
                    # Sleep for a nanosecond so other handlers can run and avoid blocking
                    await gen.sleep(0.000000001)


class ApiResourceDownloadHandler(BaseHandler):

    def get(self, token):
        try:
            decoded_payload = jwt.decode(
                token, JWT_DOWNLOAD_SECRET, algorithms=['HS256'], options={'require': ['exp']},
            )

            file_name = decoded_payload['file_name']
            if decoded_payload.get('service_export'):
                self.write_service_export(decoded_payload['service_export'], file_name)
                return
            file_list = decoded_payload['file_list']
            self.ignore_folder_structure = decoded_payload['ignore_folder_structure']

            self.abs_repo_path = os.path.realpath(get_repo_path())

            relative_file_list = list(map(self.relative_path_mapping, file_list))

            try:
                with self.get_file_pointer(file_list, relative_file_list) as file_pointer:
                    while True:
                        _buffer = file_pointer.read(4096)
                        if not _buffer:
                            break
                        self.write(_buffer)
            except Exception as e:
                self.set_status(400)
                self.write(f'Error fetching file {file_name}.\n{e}')

            self.set_header('Content-Type', 'application/force-download')
            self.set_header('Content-Disposition', f'attachment; filename={file_name}')
            self.flush()
        except jwt.exceptions.ExpiredSignatureError:
            self.set_status(400)
            self.write('Download token is expired.')
        except jwt.exceptions.InvalidTokenError:
            self.set_status(400)
            self.write('Download token is invalid.')
        except ValueError as e:
            self.set_status(400)
            self.write(f'Attempt at fetching file outside of project folder: {e}')

    def write_service_export(self, name, file_name):
        """The zip of a service exported from the app (pipeline_services/exports.py)."""
        from mage_ai.pipeline_services.exports import zip_export

        try:
            archive = zip_export(get_repo_path(), name)
        except (FileNotFoundError, ValueError) as error:
            self.set_status(404)
            self.write(str(error))
            return
        with archive:
            self.set_header('Content-Type', 'application/zip')
            self.set_header('Content-Disposition', f'attachment; filename={file_name}')
            while True:
                chunk = archive.read(65536)
                if not chunk:
                    break
                self.write(chunk)
        self.flush()

    # file pointer points to either a singular file or a temporary zip
    def get_file_pointer(self, file_list, relative_file_list):
        if len(file_list) == 1:
            return open(file_list[0], 'rb')
        return self.zip_files(file_list, relative_file_list)

    # creates a temporary zip and returns the (open) file pointer
    def zip_files(self, file_list, relative_file_list):
        zip_file = tempfile.NamedTemporaryFile(suffix='.zip', mode='w+b')
        with zipfile.ZipFile(zip_file, 'w') as zipf:
            for path, relative in zip(file_list, relative_file_list):
                zipf.write(path, relative)
        zip_file.seek(0)  # set cursor to start of file to prepare for content extraction
        return zip_file

    def relative_path_mapping(self, path):
        abs_path = os.path.realpath(path)
        common_ground = os.path.commonpath([self.abs_repo_path, abs_path])

        # trying to access files outside of the project folder
        if common_ground != self.abs_repo_path:
            raise ValueError(abs_path)

        return (os.path.basename(abs_path)
                if self.ignore_folder_structure
                else os.path.relpath(abs_path, common_ground))
