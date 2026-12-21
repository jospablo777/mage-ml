import argparse
import asyncio
import atexit
import json
import os
import re
import shutil
import signal
import stat
import sys
import threading
import traceback
import webbrowser
from datetime import datetime
from typing import List, Optional, Tuple, Union

import pytz
import tornado.ioloop
import tornado.web
from sqlalchemy import or_
from tornado import autoreload
from tornado.ioloop import PeriodicCallback
from tornado.log import enable_pretty_logging
from tornado.options import options

from mage_ai.authentication.passwords import (
    create_bcrypt_hash,
    generate_salt,
    verify_password,
)
from mage_ai.cache.block import BlockCache
from mage_ai.cache.block_action_object import BlockActionObjectCache
from mage_ai.cache.dbt.cache import DBTCache
from mage_ai.cache.file import FileCache
from mage_ai.cache.pipeline import PipelineCache
from mage_ai.cache.tag import TagCache
from mage_ai.cluster_manager.constants import ClusterType
from mage_ai.cluster_manager.manage import check_auto_termination
from mage_ai.data_preparation.models.project import Project
from mage_ai.data_preparation.models.project.constants import FeatureUUID
from mage_ai.data_preparation.preferences import get_preferences
from mage_ai.data_preparation.repo_manager import (
    ProjectType,
    get_cluster_type,
    get_project_type,
    get_project_uuid,
    init_project_uuid,
    init_repo,
    update_settings_on_metadata_change,
)
from mage_ai.data_preparation.shared.constants import MANAGE_ENV_VAR
from mage_ai.orchestration.constants import Entity
from mage_ai.orchestration.db import db_connection, safe_db_query, set_db_schema
from mage_ai.orchestration.db.database_manager import database_manager
from mage_ai.orchestration.db.models.oauth import Oauth2Application, Role, User
from mage_ai.orchestration.utils.distributed_lock import DistributedLock
from mage_ai.server import shutdown_watchdog
from mage_ai.server.api.apps import AppProxyHandler
from mage_ai.server.api.base import BaseHandler
from mage_ai.server.api.blocks import ApiPipelineBlockAnalysisHandler
from mage_ai.server.api.delta_sharing import routes as delta_sharing_routes
from mage_ai.server.api.downloads import ApiDownloadHandler, ApiResourceDownloadHandler
from mage_ai.server.api.events import (
    ApiEventHandler,
    ApiEventMatcherDetailHandler,
    ApiEventMatcherListHandler,
)
from mage_ai.server.api.pipeline_documentation import (
    PipelineDocumentationImageHandler,
    PipelineDocumentationRenderHandler,
)
from mage_ai.server.api.reports import ReportPageHandler
from mage_ai.server.api.runs import ApiRunHandler
from mage_ai.server.api.triggers import ApiTriggerPipelineHandler
from mage_ai.server.api.v1 import (
    ApiChildDetailHandler,
    ApiChildListHandler,
    ApiListHandler,
    ApiResourceDetailHandler,
    ApiResourceListHandler,
)
from mage_ai.server.constants import DATA_PREP_SERVER_PORT
from mage_ai.server.docs_server import run_docs_server
from mage_ai.server.events.stream import EventStreamHandler
from mage_ai.server.file_observer import watch_metadata
from mage_ai.server.kernel_output_parser import for_runs, parse_output_message
from mage_ai.server.kernel_watch import KernelWatch
from mage_ai.server.listen import listen_host, reach_message
from mage_ai.server.logger import Logger
from mage_ai.server.scheduler_manager import (
    SCHEDULER_AUTO_RESTART_INTERVAL,
    check_scheduler_status,
    scheduler_manager,
)
from mage_ai.server.setup import initialize_globals
from mage_ai.server.static.files import StaticFileHandler
from mage_ai.server.subscriber import get_messages
from mage_ai.server.terminal_server import (
    MageTermManager,
    MageUniqueTermManager,
    TerminalWebsocketServer,
)
from mage_ai.server.websocket_server import WebSocketServer
from mage_ai.services.redis.redis import init_redis_client
from mage_ai.services.spark.models.applications import Application
from mage_ai.services.ssh.aws.emr.utils import file_path as file_path_aws_emr
from mage_ai.settings import (
    AUTHENTICATION_MODE,
    DEFAULT_OWNER_EMAIL,
    DEFAULT_OWNER_PASSWORD,
    DEFAULT_OWNER_USERNAME,
    DISABLE_AUTO_BROWSER_OPEN,
    DISABLE_AUTORELOAD,
    ENABLE_PROMETHEUS,
    OAUTH2_APPLICATION_CLIENT_ID,
    OTEL_EXPORTER_OTLP_ENDPOINT,
    REDIS_URL,
    REQUESTS_BASE_PATH,
    REQUIRE_USER_AUTHENTICATION,
    REQUIRE_USER_PERMISSIONS,
    ROUTES_BASE_PATH,
    SERVER_LOGGING_FORMAT,
    SERVER_VERBOSITY,
    SHELL_COMMAND,
    USE_UNIQUE_TERMINAL,
    get_settings_value,
)
from mage_ai.settings.keys import LDAP_ADMIN_USERNAME
from mage_ai.settings.repo import (
    DEFAULT_MAGE_DATA_DIR,
    MAGE_CLUSTER_TYPE_ENV_VAR,
    MAGE_PROJECT_TYPE_ENV_VAR,
    get_metadata_path,
    get_repo_name,
    get_variables_dir,
    set_repo_path,
)
from mage_ai.shared.constants import ENV_VAR_INSTANCE_TYPE, InstanceType
from mage_ai.shared.environments import is_debug, is_dev
from mage_ai.shared.io import chmod
from mage_ai.shared.logger import LoggingLevel, set_logging_format
from mage_ai.shared.singletons.memory import get_memory_manager_controller
from mage_ai.shared.utils import is_port_in_use

EXPORTS_FOLDER = 'frontend_dist'
BASE_PATH_EXPORTS_FOLDER = 'frontend_dist_base_path'
BASE_PATH_TEMPLATE_EXPORTS_FOLDER = 'frontend_dist_base_path_template'
BASE_PATH_PLACEHOLDER = 'CLOUD_NOTEBOOK_BASE_PATH_PLACEHOLDER_'

lock = DistributedLock()
logger = Logger().new_server_logger(__name__)


class ActivityTracker:
    def __init__(self):
        self.latest_activity = None
        self.redis_client = init_redis_client(REDIS_URL)

    def get_latest_activity(self) -> Optional[datetime]:
        if self.redis_client:
            latest_activity_ts = self.redis_client.get('latest_activity')
            if latest_activity_ts:
                return datetime.fromisoformat(latest_activity_ts)
            else:
                return None
        return self.latest_activity

    def update_latest_activity(self) -> None:
        if self.redis_client and lock.try_acquire_lock('activity_tracker', timeout=10):
            self.redis_client.set('latest_activity', datetime.now(tz=pytz.UTC).isoformat())
        else:
            self.latest_activity = datetime.now(tz=pytz.UTC)


latest_user_activity = ActivityTracker()


class MainPageHandler(tornado.web.RequestHandler):
    def get(self, *args, **kwargs):
        self.render('index.html')


class NotFoundPageHandler(tornado.web.RequestHandler):
    """Paths no route matches get the app's 404 page, not Tornado's plain text."""

    def prepare(self):
        self.set_status(404)
        self.render('404.html')


class PipelineRunsPageHandler(tornado.web.RequestHandler):
    def get(self, *args):
        self.render('pipeline-runs.html')


class ManagePageHandler(tornado.web.RequestHandler):
    def get(self, *args):
        self.render('manage.html')


class ApiSchedulerHandler(BaseHandler):
    def get(self, action_type=None):
        self.write(dict(scheduler=dict(status=scheduler_manager.get_status())))

    def post(self, action_type):
        if action_type == 'start':
            scheduler_manager.start_scheduler()
        elif action_type == 'stop':
            scheduler_manager.stop_scheduler()
        self.write(dict(scheduler=dict(status=scheduler_manager.get_status())))


class PrometheusMetricsHandler(BaseHandler):
    def get(self):
        import prometheus_client

        self.set_header('Content-Type', prometheus_client.CONTENT_TYPE_LATEST)
        self.write(prometheus_client.generate_latest(prometheus_client.REGISTRY))


def replace_base_path(base_path: str) -> str:
    """
    This function will create the BASE_PATH_EXPORTS_FOLDER and replace all the
    occurrences of CLOUD_NOTEBOOK_BASE_PATH_PLACEHOLDER_ with the base_path parameter.

    Args:
        base_path (str): The base path to replace the placeholder with.

    Returns:
        str: The path of the frontend static export folder with the replaced base paths.
    """
    src = os.path.join(os.path.dirname(__file__), BASE_PATH_TEMPLATE_EXPORTS_FOLDER)

    directory = get_variables_dir()
    # get_variables_dir can return an s3 path. In that case, use the DEFAULT_MAGE_DATA_DIR
    # directory.
    if directory.startswith('s3'):
        directory = os.path.join(os.path.expanduser(DEFAULT_MAGE_DATA_DIR), get_repo_name())
        os.makedirs(directory, exist_ok=True)
    dst = os.path.join(directory, BASE_PATH_EXPORTS_FOLDER)
    if os.path.exists(dst):
        shutil.rmtree(dst)
    shutil.copytree(src, dst)
    chmod(dst, stat.S_IRWXU)
    for path, _, files in os.walk(os.path.abspath(dst)):
        for filename in files:
            if filename.endswith(('.html', '.js', '.css')):
                filepath = os.path.join(path, filename)
                with open(filepath, encoding='utf-8') as f:
                    s = f.read()
                s = s.replace(BASE_PATH_PLACEHOLDER, base_path)
                s = re.sub(
                    r'''(url\(\s*['"]?)/fonts/''',
                    lambda match: f'{match[1]}/{base_path}/fonts/',
                    s,
                )
                s = s.replace('href="/favicon.ico"', f'href="/{base_path}/favicon.ico"')
                # replace favicon
                with open(filepath, 'w', encoding='utf-8') as f:
                    f.write(s)
    return dst


def make_app(
    template_dir: Optional[str] = None,
    update_routes: bool = False,
    status_only: bool = False,
):
    shell_command = SHELL_COMMAND
    if shell_command is None:
        shell_command = 'bash'
        if os.name == 'nt':
            shell_command = 'cmd'
    term_klass = MageTermManager
    if USE_UNIQUE_TERMINAL:
        term_klass = MageUniqueTermManager
    term_manager = term_klass(shell_command=[shell_command])

    if template_dir is None:
        template_dir = os.path.join(os.path.dirname(__file__), EXPORTS_FOLDER)

    routes_base = [
        # API v1 routes
        (
            r'/api/status(?:es)?',
            ApiListHandler,
            {
                'resource': 'statuses',
                'bypass_oauth_check': True,
                'is_health_check': True,
            },
        ),
    ]
    routes_full = routes_base + [
        (r'/?', MainPageHandler),
        (r'/files', MainPageHandler),
        (r'/overview', MainPageHandler),
        (r'/oauth', MainPageHandler),
        (r'/pipelines', MainPageHandler),
        (r'/pipelines/(.*)', MainPageHandler),
        (r'/pipeline-runs', PipelineRunsPageHandler),
        (r'/settings', MainPageHandler),
        (r'/settings/(.*)', MainPageHandler),
        (r'/sign-in', MainPageHandler),
        (r'/terminal', MainPageHandler),
        (r'/triggers', MainPageHandler),
        (r'/manage', MainPageHandler),
        (r'/manage/(.*)', MainPageHandler),
        (r'/templates', MainPageHandler),
        (r'/version-control', MainPageHandler),
        (r'/monitors', MainPageHandler),
        (r'/incidents', MainPageHandler),
        (r'/promotions', MainPageHandler),
        (r'/reports', MainPageHandler),
        (r'/apps/(?P<name>[a-z][a-z0-9_]{0,63})(?P<rest>/.*)?', AppProxyHandler),
        *delta_sharing_routes(),
        (
            r'/reports/(?P<name>[a-z][a-z0-9_]{0,63})/(?P<render_id>[\w\-]+)',
            ReportPageHandler,
        ),
        (r'/ingestion', MainPageHandler),
        (r'/datasets', MainPageHandler),
        (r'/shares', MainPageHandler),
        (r'/feature-stores', MainPageHandler),
        (r'/block-layout', MainPageHandler),
        (r'/services', MainPageHandler),
        (r'/workers', MainPageHandler),
        (r'/workers/(.*)', MainPageHandler),
        (r'/pipeline-dependencies', MainPageHandler),
        (r'/compute', MainPageHandler),
        (r'/secrets', MainPageHandler),
        (r'/platform/(.*)', MainPageHandler),
        (r'/v2', MainPageHandler),
        (r'/v2/(.*)', MainPageHandler),
        (r'/event-streams/(?P<uuid>[\w\-\%2f\.]+)', EventStreamHandler),
        (
            r'/_next/static/(.*)',
            StaticFileHandler,
            {'path': os.path.join(template_dir, '_next', 'static')},
        ),
        (
            r'/fonts/(.*)',
            StaticFileHandler,
            {'path': os.path.join(template_dir, 'fonts')},
        ),
        (
            r'/images/(.*)',
            StaticFileHandler,
            {'path': os.path.join(template_dir, 'images')},
        ),
        (
            r'/monaco-editor/(.*)',
            StaticFileHandler,
            {'path': os.path.join(template_dir, 'monaco-editor')},
        ),
        (
            r'/(favicon.ico)',
            StaticFileHandler,
            {'path': template_dir},
        ),
        (r'/websocket/', WebSocketServer),
        (r'/websocket/terminal', TerminalWebsocketServer, {'term_manager': term_manager}),
        # A pipeline's documentation images and rendered Quarto document (not JSON).
        (
            r'/api/pipeline_documentations/(?P<pipeline_uuid>\w+)/images/(?P<path>.+)',
            PipelineDocumentationImageHandler,
        ),
        (
            r'/api/pipeline_documentations/(?P<pipeline_uuid>\w+)/rendered',
            PipelineDocumentationRenderHandler,
        ),
        # Not sure what is using this, perhaps the event triggering via Lambda?
        (r'/api/events', ApiEventHandler),
        (r'/api/event_matchers', ApiEventMatcherListHandler),
        (r'/api/event_matchers/(?P<event_matcher_id>\w+)', ApiEventMatcherDetailHandler),
        # TODO: This call is not easily removed from the frontend so will change this
        # in a future PR.
        (
            r'/api/pipelines/(?P<pipeline_uuid>\w+)/blocks/(?P<block_uuid>[\w\-\%2f\.]+)/analyses',
            ApiPipelineBlockAnalysisHandler,
        ),
        # Trigger pipeline via API
        # Original route for backwards compatibility
        (
            r'/api/pipeline_schedules/(?P<pipeline_schedule_id>\w+)/pipeline_runs/(?P<token>\w+)',
            ApiTriggerPipelineHandler,
        ),
        (
            r'/api/pipeline_schedules/(?P<pipeline_schedule_id>\w+)/api_trigger',
            ApiTriggerPipelineHandler,
        ),
        # Run a single block and get a response immediately
        (
            r'/api/runs',
            ApiRunHandler,
        ),
        (
            r'/api/runs/(?P<token>\w+)',
            ApiRunHandler,
        ),
        # Download block output
        (
            r'/api/pipelines/(?P<pipeline_uuid>\w+)/block_outputs/'
            r'(?P<block_uuid>[\w\-\%2f\.(/.*)?]+)/downloads',
            ApiDownloadHandler,
        ),
        # Download resource
        (r'/api/downloads/(?P<token>[\w/%.-]+)', ApiResourceDownloadHandler),
        # Override the APIs that contains file path
        (r'/api/(?P<resource>file_contents)/(?P<pk>.+)', ApiResourceDetailHandler),
        (
            r'/api/(?P<resource>pipelines)/(?P<pk>[\w\-\%2f\.]+)'
            r'/(?P<child>blocks)/(?P<child_pk>.+)',
            ApiChildDetailHandler
        ),
        (
            r'/api/(?P<resource>files)/(?P<pk>.+)'
            r'/(?P<child>file_versions)',
            ApiChildListHandler
        ),
        # Override APIs with encoded resource ID
        (
            r'/api/(?P<resource>page_block_layouts)/(?P<pk>.+)',
            ApiResourceDetailHandler,
        ),
        (
            r'/api/(?P<resource>block_outputs)/(?P<pk>.+)',
            ApiResourceDetailHandler,
        ),
        (
            r'/api/(?P<resource>git_custom_branches)/(?P<pk>.+)',
            ApiResourceDetailHandler,
        ),
        # Generic API patterns
        (
            r'/api/(?P<resource>\w+)/(?P<pk>[\w\-\%2f\.]+)'
            r'/(?P<child>\w+)/(?P<child_pk>[\w\-\%2f\.]+)',
            ApiChildDetailHandler,
        ),
        (
            r'/api/(?P<resource>\w+)/(?P<pk>[\w\-\%2f\.]+)/(?P<child>\w+)',
            ApiChildListHandler,
        ),
        (
            r'/api/(?P<resource>\w+)/(?P<pk>[\w\-\%2f\.]+)',
            ApiResourceDetailHandler,
        ),
        (r'/api/(?P<resource>\w+)', ApiResourceListHandler),
        (r'/api/(?P<resource>\w+)/(?P<pk>.+)', ApiResourceDetailHandler),
        (r'/files', MainPageHandler),
        (r'/global-data-products', MainPageHandler),
        (r'/global-data-products/(?P<uuid>\w+)', MainPageHandler),
        (r'/global-hooks', MainPageHandler),
        (r'/global-hooks/(?P<uuid>[\w\-\%2f\.]+)', MainPageHandler),
        (r'/templates', MainPageHandler),
        (r'/templates/(?P<uuid>[\w\-\%2f\.]+)', MainPageHandler),
        (r'/version-control', MainPageHandler),
    ]

    if status_only:
        routes = routes_base
    else:
        routes = routes_full

    if ENABLE_PROMETHEUS or OTEL_EXPORTER_OTLP_ENDPOINT:
        from opentelemetry.instrumentation.tornado import TornadoInstrumentor

        TornadoInstrumentor().instrument()
        logger.info('OpenTelemetry instrumentation enabled.')

    if OTEL_EXPORTER_OTLP_ENDPOINT:
        logger.info(f'OTEL_EXPORTER_OTLP_ENDPOINT: {OTEL_EXPORTER_OTLP_ENDPOINT}')

        from opentelemetry import trace
        from opentelemetry.exporter.otlp.proto.grpc.trace_exporter import (
            OTLPSpanExporter,
        )
        from opentelemetry.sdk.resources import Resource
        from opentelemetry.sdk.trace import TracerProvider
        from opentelemetry.sdk.trace.export import BatchSpanProcessor

        service_name = 'mage-ai-server'
        resource = Resource(
            attributes={
                'service.name': service_name,
            }
        )

        # Set up a TracerProvider and attach an OTLP exporter to it
        trace.set_tracer_provider(TracerProvider(resource=resource))
        tracer_provider = trace.get_tracer_provider()

        # Configure OTLP exporter
        otlp_exporter = OTLPSpanExporter(
            # Endpoint of your OpenTelemetry Collector
            endpoint=OTEL_EXPORTER_OTLP_ENDPOINT,
            # Use insecure channel if your collector does not support TLS
            insecure=True,
        )

        # Attach the OTLP exporter to the TracerProvider
        span_processor = BatchSpanProcessor(otlp_exporter)
        tracer_provider.add_span_processor(span_processor)

    if ENABLE_PROMETHEUS:
        from opentelemetry import metrics
        from opentelemetry.exporter.prometheus import PrometheusMetricReader
        from opentelemetry.instrumentation.tornado import TornadoInstrumentor
        from opentelemetry.sdk.metrics import MeterProvider
        from opentelemetry.sdk.resources import SERVICE_NAME, Resource

        TornadoInstrumentor().instrument()
        # Service name is required for most backends
        resource = Resource(attributes={SERVICE_NAME: 'mage'})

        # Initialize PrometheusMetricReader which pulls metrics from the SDK
        # on-demand to respond to scrape requests
        reader = PrometheusMetricReader()
        provider = MeterProvider(resource=resource, metric_readers=[reader])
        metrics.set_meter_provider(provider)
        # Pipeline and block runs, from the database at each scrape.
        from mage_ai.server import run_metrics

        run_metrics.register()
        routes += [(r'/metrics', PrometheusMetricsHandler)]

    if update_routes:
        updated_routes = []
        for route in routes:
            updated_routes.append((route[0].replace('/', f'/{ROUTES_BASE_PATH}/', 1), *route[1:]))
    else:
        updated_routes = routes

    file_path = file_path_aws_emr()
    if not os.path.exists(file_path):
        os.makedirs(os.path.dirname(file_path), exist_ok=True)
        with open(file_path, 'w', encoding='utf-8') as f:
            f.write(json.dumps({}))

    if is_dev() and not DISABLE_AUTORELOAD:
        should_autoreload = True
        autoreload.add_reload_hook(scheduler_manager.stop_scheduler)
        autoreload.watch(file_path)
    else:
        should_autoreload = False

    return tornado.web.Application(
        updated_routes,
        autoreload=should_autoreload,
        default_handler_class=NotFoundPageHandler,
        template_path=template_dir,
    )


def default_password_warning(users: List) -> Optional[str]:
    """A warning when an owner still signs in with the password every install starts with."""
    for user in users:
        password_hash = getattr(user, 'password_hash', None)
        if not password_hash:
            continue
        try:
            unchanged = verify_password('admin', password_hash)
        except ValueError:
            continue
        if unchanged:
            name = user.email or user.username
            return (
                f'The owner account {name} still has the default password "admin". Anyone who '
                'can reach this server can sign in as owner and run code on it. Change the '
                'password in Settings > Workspace > Users.'
            )
    return None


INITIAL_OWNER_PASSWORD_FILE = 'initial_owner_password'


def owner_password_for_a_new_server(host: Optional[str]) -> Tuple[str, Optional[str]]:
    """
    (password, file it was written to) for the owner a server creates. On a server others can
    reach (a container, --host 0.0.0.0) the owner got the password every install starts with,
    "admin", and anyone who reached it signed in as owner and ran code on it. There a random
    password is made unless DEFAULT_OWNER_PASSWORD names one, and written to a file only the
    server's user reads. On this machine only (localhost), "admin" stays.
    """
    import secrets as random_secrets

    from mage_ai.server.listen import is_loopback
    from mage_ai.settings.secret_generation import jwt_secret_path

    chosen = os.getenv('DEFAULT_OWNER_PASSWORD') or (
        DEFAULT_OWNER_PASSWORD if DEFAULT_OWNER_PASSWORD != 'admin' else None
    )
    if chosen or host is None or is_loopback(host):
        return chosen or DEFAULT_OWNER_PASSWORD, None
    password = random_secrets.token_urlsafe(12)
    path = os.path.join(os.path.dirname(jwt_secret_path()), INITIAL_OWNER_PASSWORD_FILE)
    try:
        os.makedirs(os.path.dirname(path), exist_ok=True)
        descriptor = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
        with os.fdopen(descriptor, 'w', encoding='utf-8') as file:
            file.write(password + '\n')
    except OSError:
        path = None
    return password, path


@safe_db_query
def initialize_user_authentication(
    project_type: ProjectType,
    host: Optional[str] = None,
) -> Oauth2Application:
    logger.info('User authentication is enabled.')
    if not os.getenv('JWT_SECRET'):
        from mage_ai.settings.secret_generation import jwt_secret, jwt_secret_path

        jwt_secret()
        logger.info(
            f'Session cookies are signed with the key in {jwt_secret_path()} (JWT_SECRET '
            'is not set). Servers on several hosts for one project need the same '
            'JWT_SECRET.')

    # Create new roles on existing users. This should only need to be run once.
    if project_type == ProjectType.SUB:
        project_uuid = get_project_uuid()
        project_uuid_truncated = project_uuid[:8]
        Role.create_default_roles(
            entity=Entity.PROJECT,
            entity_id=project_uuid,
            name_func=lambda role: f'{role}_{project_uuid_truncated}',
        )
        default_owner_role = Role.get_role(f'{Role.DefaultRole.OWNER}_{project_uuid_truncated}')
    else:
        Role.create_default_roles()
        default_owner_role = Role.get_role(Role.DefaultRole.OWNER)

    # Fetch legacy owner user to check if we need to batch update the users with new roles.
    legacy_owner_user = User.query.filter(User._owner == True).first()  # noqa: E712
    global_owner_role = Role.get_role(Role.DefaultRole.OWNER)
    owner_users = global_owner_role.users if global_owner_role else []
    if not legacy_owner_user and len(owner_users) == 0:
        logger.info('User with owner permission doesn’t exist, creating owner user.')
        if AUTHENTICATION_MODE.lower() == 'ldap':
            username = get_settings_value(LDAP_ADMIN_USERNAME, 'admin')
            user = User.query.filter(User.username == username).first()
            if not user:
                user = User.create(
                    roles_new=[default_owner_role],
                    username=get_settings_value(LDAP_ADMIN_USERNAME, 'admin'),
                )
        else:
            password_salt = generate_salt()
            user = User.query.filter(
                or_(
                    User.email == DEFAULT_OWNER_EMAIL,
                    User.username == DEFAULT_OWNER_USERNAME,
                ),
            ).first()
            if not user:
                password, password_file = owner_password_for_a_new_server(host)
                user = User.create(
                    email=DEFAULT_OWNER_EMAIL,
                    password_hash=create_bcrypt_hash(password, password_salt),
                    password_salt=password_salt,
                    roles_new=[default_owner_role],
                    username=DEFAULT_OWNER_USERNAME,
                )
                if password != DEFAULT_OWNER_PASSWORD:
                    where = f' It is also in {password_file}.' if password_file else ''
                    logger.warning(
                        f'This server can be reached from other machines, so its owner '
                        f'account {DEFAULT_OWNER_EMAIL} was created with the password '
                        f'{password} instead of "admin".{where} Sign in with it and change it '
                        'in Settings > Workspace > Users, or set DEFAULT_OWNER_PASSWORD before '
                        'the first start.'
                    )
        owner_user = user
    else:
        if legacy_owner_user and not legacy_owner_user.roles_new:
            User.batch_update_user_roles()
        owner_user = next(iter(owner_users), None) or legacy_owner_user

    warning = default_password_warning(list(owner_users) or [owner_user])
    if warning:
        from mage_ai.server.listen import is_loopback

        if host is not None and not is_loopback(host):
            # Reachable from other machines with the password every install starts with.
            logger.error(warning)
        else:
            logger.warning(warning)

    oauth_client = Oauth2Application.query.filter(
        Oauth2Application.client_id == OAUTH2_APPLICATION_CLIENT_ID,
    ).first()
    if not oauth_client:
        logger.info('OAuth2 application doesn’t exist for frontend, creating OAuth2 application.')
        oauth_client = Oauth2Application.create(
            client_id=OAUTH2_APPLICATION_CLIENT_ID,
            client_type=Oauth2Application.ClientType.PUBLIC,
            name='frontend',
            user_id=owner_user.id,
        )

    return oauth_client


async def _initialize_cache(name: str, building) -> None:
    """
    A cache built at start, which the server can run without: one that could not be written
    (a full disk under MAGE_DATA_DIR) stopped the server from starting at all.
    """
    import errno

    try:
        await building
    except Exception as error:
        if isinstance(error, OSError) and error.errno == errno.ENOSPC:
            logger.error(
                f'The {name} was not saved: the disk is full ({error.filename}). MageML starts '
                'without it; free space under MAGE_DATA_DIR (Settings > Server health shows '
                'what uses it).')
        else:
            logger.exception(f'Building the {name} failed; MageML starts without it.')
        if is_debug():
            raise


async def main(
    host: Union[str, None] = None,
    port: Union[str, None] = None,
    project: Union[str, None] = None,
    project_type: ProjectType = ProjectType.STANDALONE,
    status_only: bool = False,
):
    stop_main_task_on_terminate()

    from mage_ai.orchestration.db import threads as db_threads
    from mage_ai.server import loop_watch

    # Threads the server hands work to give their database connection back after each
    # task: they kept one each, and the pool ran out (I-919).
    db_threads.install(asyncio.get_running_loop())
    loop_watch.start_if_enabled(asyncio.get_running_loop())

    if not status_only:
        from mage_ai.server.active_kernel import switch_active_kernel
        from mage_ai.server.kernels import DEFAULT_KERNEL_NAME

        switch_active_kernel(DEFAULT_KERNEL_NAME)

    # Update base path if environment variable is set
    update_routes = False
    template_dir = None
    if REQUESTS_BASE_PATH or ROUTES_BASE_PATH:
        try:
            if REQUESTS_BASE_PATH:
                template_dir = replace_base_path(REQUESTS_BASE_PATH)
            if ROUTES_BASE_PATH:
                update_routes = True
        except Exception:
            logger.warning(
                'Server failed to replace base path with error:\n%s',
                traceback.format_exc(),
            )
            logger.warning('Continuing with default routes...')

    app = make_app(
        template_dir=template_dir,
        update_routes=update_routes,
        status_only=status_only,
    )

    port = int(port)
    requested_port = port
    max_port = port + 100
    try:
        while is_port_in_use(port, host=host):
            if port > max_port:
                raise Exception(
                    f'Ports {requested_port} to {max_port} are all in use. Stop the processes '
                    'using them, or choose another port with --port.'
                )
            port += 1
    except OSError:
        logger.error(f'Socket error while trying to find an open port. Defaulting to port {port}')
    if port != requested_port:
        logger.warning(
            f'Port {requested_port} is in use, so MageML runs on port {port}. Choose another '
            'port with --port.'
        )

    from mage_ai.server import gateway

    if gateway.enabled():
        # The server takes a loopback port of its own; the gateway takes the user's port.
        upstream_port = gateway.free_loopback_port()
        app.listen(upstream_port, address='127.0.0.1')
        gateway.start(host, port, upstream_port)
        logger.info(f'The Rust gateway serves port {port} for the server on {upstream_port}.')
    else:
        app.listen(port, address=host)
    logger.info(reach_message(host, port))

    # The URL names localhost for every interface; `host` stays what the server listens on,
    # which the owner's password depends on: replaced here, a server on every interface
    # made its owner with "admin" as one on this machine only does (L-295).
    url = f'http://{host or "localhost"}:{port}'
    if update_routes:
        url = f'{url}/{ROUTES_BASE_PATH}'

    if not DISABLE_AUTO_BROWSER_OPEN and not status_only:
        open_browser(url)
    logger.info(f'MageML is running at {url} and serving project {project}')

    # Samples the server's load and memory for the health page (server/health.py).
    from mage_ai.server import health

    health.start()

    # The project's LLM gateway when it has llm.yaml: block runs started from here on get
    # its address and token. A gateway that cannot start leaves the server up; blocks that
    # call it get the reason.
    from mage_ai import llm_gateway

    try:
        llm_gateway.ensure_started()
    except Exception as error:  # noqa: BLE001 - the server runs without it
        logger.error(f'The LLM gateway did not start: {error}')

    db_connection.start_session(force=True)
    latest_user_activity.update_latest_activity()

    # Git sync if option is enabled
    preferences = get_preferences()
    if preferences.sync_config:
        try:
            from mage_ai.data_preparation.sync import GitConfig
            from mage_ai.data_preparation.sync.git_sync import GitSync

            sync_config = GitConfig.load(config=preferences.sync_config)
            sync = GitSync(sync_config, setup_repo=True)
            if sync_config.remote_repo_link and sync_config.sync_on_start is True:
                try:
                    sync.sync_data()
                    logger.info(
                        f'Successfully synced data from git repo: {sync_config.remote_repo_link}'
                        f', branch: {sync_config.branch}'
                    )
                except Exception:
                    logger.exception(
                        f'Failed to sync data from git repo: {sync_config.remote_repo_link}'
                        f', branch: {sync_config.branch}'
                    )
        except Exception:
            logger.exception('Failed to set up git repo')

    if not status_only:
        # Initialize web server related settings and cache
        if REQUIRE_USER_AUTHENTICATION:
            initialize_user_authentication(project_type, host=host)

        if REQUIRE_USER_PERMISSIONS:
            logger.info('User permissions requirement is enabled.')

        try:
            logger.info('Initializing block cache.')
            logger.info('Initializing pipeline cache.')
            await BlockCache.initialize_cache(replace=True, caches=[PipelineCache])
        except Exception as err:
            print(f'[ERROR] PipelineCache.initialize_cache: {err}.')
            if is_debug():
                raise err

        logger.info('Initializing tag cache.')
        await _initialize_cache('tag cache', TagCache.initialize_cache(replace=True))

        project_model = Project(root_project=True)
        logger.info('Initializing block action object cache.')
        await _initialize_cache(
            'block action object cache',
            BlockActionObjectCache.initialize_cache(project=project_model, replace=True),
        )

        try:
            from mage_ai.orchestration import compilation
            from mage_ai.settings.repo import get_repo_path

            # Pipelines with active triggers compile ahead of their next run.
            compilation.compile_active_pipelines(get_repo_path())
        except Exception as err:
            print(f'[ERROR] compile_active_pipelines: {err}.')

        if project_model:
            if project_model.spark_config and project_model.is_feature_enabled(
                FeatureUUID.COMPUTE_MANAGEMENT
            ):
                Application.clear_cache()

            if project_model.is_feature_enabled(FeatureUUID.DBT_V2):
                try:
                    logger.info('Initializing dbt cache.')
                    dbt_cache = await DBTCache.initialize_cache_async(
                        replace=True,
                        root_project=True,
                    )
                    logger.info(f'dbt cached in {dbt_cache.file_path}')
                except Exception as err:
                    print(f'[ERROR] DBTCache.initialize_cache: {err}.')
                    if is_debug():
                        raise err

            if project_model.is_feature_enabled(FeatureUUID.COMMAND_CENTER):
                try:
                    logger.info('Initializing file cache.')
                    file_cache = FileCache.initialize_cache_with_settings(replace=True)
                    count = len(file_cache._temp_data) if file_cache._temp_data else 0
                    logger.info(
                        f'{count} files cached in {file_cache.file_path}.',
                    )
                except Exception as err:
                    print(f'[ERROR] FileCache.initialize_cache_with_settings: {err}.')
                    if is_debug():
                        raise err

        try:
            from mage_ai.services.ssh.aws.emr.models import create_tunnel

            tunnel = create_tunnel(
                clean_up_on_failure=True,
                project=project_model,
            )
            if tunnel:
                print(f'SSH tunnel active: {tunnel.is_active()}')
        except Exception as err:
            print(f'[WARNING] SSH tunnel failed to create and connect: {err}')

    if ProjectType.MAIN == project_type:
        # Check scheduler status periodically
        auto_termination_callback = PeriodicCallback(
            lambda: check_auto_termination(get_cluster_type()),
            60_000,
        )
        auto_termination_callback.start()
    else:
        # Check scheduler status periodically
        periodic_callback = PeriodicCallback(
            check_scheduler_status,
            SCHEDULER_AUTO_RESTART_INTERVAL,
        )
        periodic_callback.start()

    # Data apps (mage_ai/apps/data_apps.py): idle ones stop; all stop with the server.
    from mage_ai.apps.data_apps import manager as data_app_manager
    from mage_ai.apps.data_apps import stop_leftovers
    from mage_ai.settings.repo import get_repo_path

    try:
        stop_leftovers(get_repo_path())
    except Exception as error:
        print(f'[WARNING] Stopping the data apps a previous server left running failed: '
              f'{error}')
    PeriodicCallback(data_app_manager.stop_idle, 60_000).start()
    atexit.register(data_app_manager.stop_all)

    # Freed memory goes back to the system, so months of large answers do not raise the
    # server's resident memory (L-212).
    from mage_ai.shared import memory_release

    memory_release.start_in_server()

    # Creates the singleton here, in the main thread.
    get_memory_manager_controller()

    update_settings_on_metadata_change()
    metadata_file = get_metadata_path(root_project=True)
    if not os.path.exists(metadata_file):
        os.makedirs(os.path.dirname(metadata_file), exist_ok=True)
        with open(metadata_file, 'w', encoding='utf-8') as f:
            f.write('')
    watch_metadata(metadata_file)

    def on_kernel_message(message: dict) -> None:
        if for_runs(message):
            WebSocketServer.send_message(parse_output_message(message))

    await get_messages(
        on_kernel_message,
        watch=KernelWatch(
            lambda: list(dict.fromkeys([*WebSocketServer.running_blocks,
                                        *WebSocketServer.sent_runs])),
            waiting=WebSocketServer.waiting_runs,
        ),
        on_lost=WebSocketServer.end_lost_runs,
    )



def open_browser(url: str) -> threading.Thread:
    """
    Opens the server's page in a browser on a thread of its own. Opened before the event
    loop started, a browser that could not be reached held every request: on a Mac without
    a session's window server (over SSH, or a service) the AppleEvent waits two minutes, and
    the server answered nothing until then (I-613).
    """
    def run():
        try:
            webbrowser.open_new_tab(url)
        except Exception as error:
            logger.info(f'Could not open a browser at {url}: {error}')

    thread = threading.Thread(target=run, name='open-browser', daemon=True)
    thread.start()
    return thread


# PostgreSQL's SQLSTATE for a refused login: no wait makes it pass.
LOGIN_REFUSED = {'28P01', '28000'}
# MySQL and MariaDB: access denied (1044, 1045) and an unknown database (1049).
MYSQL_LOGIN_REFUSED = {1044, 1045, 1049}


def _metadata_database_refused(error, reason: str) -> bool:
    """A login or database the server refuses: waiting does not make it pass."""
    cause = getattr(error, 'orig', None)
    if getattr(cause, 'pgcode', None) in LOGIN_REFUSED or 'authentication failed' in reason:
        return True
    number = getattr(cause, 'errno', None)
    if not isinstance(number, int) and getattr(cause, 'args', None):
        number = cause.args[0]
    return type(cause).__module__.startswith(('pymysql', 'MySQLdb', 'mysql')) and \
        number in MYSQL_LOGIN_REFUSED


def relocate_project_rows(move: bool = True) -> None:
    """
    Before the scheduler's first pass: a project restored or moved to another path gets its
    triggers, secrets and jobs re-pointed, or a warning naming them (L-285). The scheduler
    syncs triggers.yaml at once, and a project that saw none of its rows made them again
    under new ids, which ran the schedules' last times again. A web server only warns
    (move=False): only an instance that runs the scheduler moves rows.
    """
    from mage_ai.orchestration.db.project_location import relocate_at_start

    relocate_at_start(move=move)


def migrate_metadata_database() -> None:
    """
    The metadata database's migrations before the server starts. It could not be opened and
    the server started anyway: it said it was running, and every request failed on the
    database (Linux campaign, L-171). A refused login ends the start at once; a database not
    there yet (one started with MageML, in compose) is waited for up to
    MAGE_DATABASE_WAIT_SECONDS (60), then ends it. Other migration errors are printed, as
    before.

    Which errors mean "not there yet" is patience.unreachable's rule, as for block runs: with
    mysql-connector-python (mage-ml[mysql]) a refused connection is a DatabaseError, not an
    OperationalError, and the server printed it and started without its database (L-286).
    """
    import time

    from sqlalchemy.exc import DBAPIError

    from mage_ai.orchestration.db.newer_database import NewerDatabase
    from mage_ai.orchestration.db.patience import unreachable

    wait = float(os.getenv('MAGE_DATABASE_WAIT_SECONDS') or 60)
    started = time.monotonic()
    while True:
        try:
            database_manager.run_migrations()
            return
        except NewerDatabase as error:
            sys.stderr.write(f'{error}\n')
            sys.exit(1)
        except DBAPIError as error:
            cause = getattr(error, 'orig', None)
            lines = str(cause if cause is not None else error).strip().splitlines()
            reason = lines[0] if lines else type(error).__name__
            refused = _metadata_database_refused(error, reason)
            if not refused and not unreachable(error):
                # A migration that fails on a database it reached: as before.
                traceback.print_exc()
                return
            if not refused and time.monotonic() - started < wait:
                print(f'Waiting for the metadata database: {reason}', file=sys.stderr)
                time.sleep(2)
                continue
            sys.stderr.write(
                f'MageML cannot open its metadata database: {reason}\n'
                'Check MAGE_DATABASE_CONNECTION_URL (or the database settings of the '
                'project).\n'
            )
            sys.exit(1)
        except Exception:
            traceback.print_exc()
            return


def start_server(
    host: str = None,
    port: str = None,
    project: str = None,
    manage: bool = False,
    dbt_docs: bool = False,
    instance_type: InstanceType = InstanceType.SERVER_AND_SCHEDULER,
    project_type: ProjectType = ProjectType.STANDALONE,
    cluster_type: ClusterType = None,
    project_uuid: str = None,
):
    from mage_ai.shared.open_files import raise_open_files_limit

    raise_open_files_limit()
    host = listen_host(host)
    port = port if port else DATA_PREP_SERVER_PORT
    project = project if project else None

    # Set project path in environment variable
    if project:
        project = os.path.realpath(project)
    else:
        project = os.path.join(os.getcwd(), 'default_repo')

    if not os.path.exists(project):
        init_repo(
            project,
            project_type=project_type,
            cluster_type=cluster_type,
            project_uuid=project_uuid,
        )
    set_repo_path(project)
    init_project_uuid(overwrite_uuid=project_uuid, root_project=True)


    set_logging_format(
        logging_format=SERVER_LOGGING_FORMAT,
        level=SERVER_VERBOSITY,
    )

    if LoggingLevel.is_valid_level(SERVER_VERBOSITY):
        options.logging = SERVER_VERBOSITY
    enable_pretty_logging()

    if dbt_docs:
        run_docs_server()
    else:
        set_db_schema()
        run_web_server_with_status_only = False
        project_type = get_project_type()
        if manage or project_type == ProjectType.MAIN:
            os.environ[MANAGE_ENV_VAR] = '1'
            # run migrations to enable user authentication
            migrate_metadata_database()
        elif instance_type == InstanceType.SERVER_AND_SCHEDULER:
            # The tables must exist before the server makes the owner user. The scheduler
            # subprocess migrated them while the server waited a fixed 5 seconds; under the
            # migrations lock its own run is now a no-op.
            migrate_metadata_database()
            relocate_project_rows()
            # Start a subprocess for scheduler
            scheduler_manager.start_scheduler()
        elif instance_type == InstanceType.SCHEDULER:
            migrate_metadata_database()
            relocate_project_rows()
            # Start a subprocess for scheduler
            scheduler_manager.start_scheduler()
            run_web_server_with_status_only = True
        elif instance_type == InstanceType.WEB_SERVER:
            # run migrations to enable user authentication
            migrate_metadata_database()
            relocate_project_rows(move=False)

        # SIGTERM ended the server at once and left the scheduler running, which kept
        # running pipelines next to the scheduler of the next server. It now exits the
        # event loop, so the scheduler stops first. Until main runs, and where the event
        # loop cannot handle signals, the handler raises SystemExit.
        signal.signal(signal.SIGTERM, _exit_on_terminate)
        try:
            # Start web server
            asyncio.run(
                main(
                    host=host,
                    port=port,
                    project=project,
                    project_type=project_type,
                    status_only=run_web_server_with_status_only,
                )
            )
        except asyncio.CancelledError:
            if not _terminated:
                raise
            raise SystemExit(128 + signal.SIGTERM)
        finally:
            _shut_down()


_terminated = False


def _shut_down() -> None:
    """The server's last steps, on every way out of start_server."""
    shutdown_watchdog.arm('the shutdown began')
    scheduler_manager.stop_scheduler()


def _exit_on_terminate(signum, _frame):
    shutdown_watchdog.arm(signal.Signals(signum).name)
    raise SystemExit(128 + signum)


def stop_main_task_on_terminate() -> None:
    """
    On SIGTERM, cancels the running task, which ends asyncio.run. Call it from the main
    task. A SystemExit raised by a signal handler is lost when the signal arrives while
    Python runs a finalizer: a server stopped while a zmq context was being collected
    printed "Exception ignored in: Context.__del__" and kept running. The event loop
    runs this handler as a callback instead.
    """
    loop = asyncio.get_running_loop()
    task = asyncio.current_task()

    def terminate():
        global _terminated
        _terminated = True
        shutdown_watchdog.arm('SIGTERM')
        task.cancel()

    try:
        loop.add_signal_handler(signal.SIGTERM, terminate)
    except (NotImplementedError, RuntimeError):
        # Windows event loops have no signal handlers.
        pass


if __name__ == '__main__':
    parser = argparse.ArgumentParser()
    parser.add_argument('--host', type=str, default=None)
    parser.add_argument('--port', type=str, default=None)
    parser.add_argument('--project', type=str, default=None)
    parser.add_argument('--manage-instance', type=str, default='0')
    parser.add_argument('--dbt-docs-instance', type=str, default='0')
    parser.add_argument('--instance-type', type=str, default='server_and_scheduler')
    args = parser.parse_args()

    host = args.host
    port = args.port
    project = args.project
    manage = args.manage_instance == '1'
    dbt_docs = args.dbt_docs_instance == '1'
    instance_type = os.getenv(ENV_VAR_INSTANCE_TYPE, args.instance_type)
    project_type = os.getenv(MAGE_PROJECT_TYPE_ENV_VAR, ProjectType.STANDALONE)
    cluster_type = os.getenv(MAGE_CLUSTER_TYPE_ENV_VAR)

    initialize_globals()

    start_server(
        host=host,
        port=port,
        project=project,
        manage=manage,
        dbt_docs=dbt_docs,
        instance_type=instance_type,
        project_type=project_type,
        cluster_type=cluster_type,
    )
