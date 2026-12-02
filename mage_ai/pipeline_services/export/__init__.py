"""
`mage export service`: pipelines of a Mage project as a standalone Docker service.

The export reads the project and writes a build context:

    <out>/
      service.json         what the service runs (see pipeline_services/service/crates/core)
      <project>/           the block files, shared code, io_config.yaml
      python/mage_ai/      the part of Mage that blocks import, and the block worker
      rust/                the Rust blocks' crates, built in the image
      build/mage_service/  the service's source, built in the image
      pyproject.toml       the Python packages the blocks need, pinned to the versions
                           that ran them, and the project's requirements.txt folded in
      uv.lock              every package and its hashes, for Linux on amd64 and arm64;
                           the image installs exactly these (uv sync --locked)
      requirements.txt     the same packages, exported from uv.lock for scanners
      manifest.json        what the export holds: versions, locks, models, file digests
      Dockerfile, compose.yaml, .dockerignore, README.md, report.txt

It only reads the project: it never syncs triggers or writes the metadata database. A
block or setting the service does not support stops the export with a reason; nothing is
dropped silently.

The package, lowest layer first (a module imports only from the ones above it
in this list):

    base           What every part of the export shares
    settings       Connection settings a service reads
    connectors     Stream connectors
    blocks         Batch blocks as the service runs them
    stream_blocks  Stream blocks the engine runs itself
    pipelines      Pipelines as manifest entries
    artifacts      The project's files a service needs beyond its blocks
    build          Building and measuring the image
    requirements   The Python packages a service needs
    image          The image's files
    project        Reading a project into a Capture
    context        Writing a capture as a build context, locking its Python packages, and
                   comparing two exports
"""
from .base import (  # noqa: F401
    BASE_PACKAGES,
    ENGINE_FEATURES,
    EXCLUDED_DISTRIBUTIONS,
    IMAGE_R_VERSION,
    MAGE_DATA_SUFFIXES,
    MAGE_EXCLUDED_DIRS,
    MAGE_EXCLUDED_PATHS,
    MAGE_ROOT,
    NOTEBOOK_TYPES,
    R_RUNNER,
    REPO_ROOT,
    RUST_BUNDLE,
    SCHEMA_VERSION,
    SERVICE_DIR,
    SERVICE_SOURCE,
    SKIPPED_PROJECT_DIRS,
    SUPPORTED_TYPES,
    TARGET_PLATFORMS,
    TEMPLATES,
    UV_VERSION,
    WORKER_PYTHONS_DIR,
    Capture,
    ExportError,
    export_time,
    service_name,
)
from .blocks import (  # noqa: F401
    DEBIAN_PACKAGE,
    R_SYSTEM_PACKAGES,
    SQL_CLIENTS,
    SQL_PROVIDERS,
    TIME_FORMATS,
    r_system_packages,
)
from .build import (  # noqa: F401
    BUILD_FAILURES,
    IMAGE_PARTS,
    build_commands,
    build_image,
    describe_image_size,
    explain_build_failure,
    image_parts,
    measure_image,
    native_platform,
    report,
)
from .connectors import (  # noqa: F401
    ACTIVEMQ_SETTINGS,
    ACTIVEMQ_SOURCE_SETTINGS,
    AMPLITUDE_COLUMN_FIELDS,
    AMPLITUDE_SINK_SETTINGS,
    CLICKHOUSE_EXPORT_SETTINGS,
    CREDENTIAL_HEADER,
    EVENT_HUBS_SETTINGS,
    FEAST_SINK_SETTINGS,
    HTTP_SINK_SETTINGS,
    IBM_MQ_CLIENT_SHA256,
    IBM_MQ_CLIENT_URL,
    IBM_MQ_CLIENT_VERSION,
    IBM_MQ_SETTINGS,
    IBM_MQ_SOURCE_SETTINGS,
    ICEBERG_SECRETS,
    ICEBERG_SETTINGS,
    INFLUXDB_SETTINGS,
    KAFKA_SETTINGS,
    KAFKA_SINK_SETTINGS,
    KAFKA_SOURCE_SETTINGS,
    MAGE_OBJECT_SINK_SETTINGS,
    MONGODB_SINK_SETTINGS,
    MONGODB_SOURCE_SETTINGS,
    MYSQL_SOURCE_SETTINGS,
    NATS_SETTINGS,
    NATS_SINK_SETTINGS,
    NATS_SOURCE_SETTINGS,
    OBJECT_STORAGE_SETTINGS,
    POSTGRES_SINK_SETTINGS,
    POSTGRES_SOURCE_SETTINGS,
    PUBSUB_SETTINGS,
    PUBSUB_SOURCE_SETTINGS,
    RABBITMQ_SETTINGS,
    RABBITMQ_SINK_SETTINGS,
    RABBITMQ_SOURCE_SETTINGS,
    SASL_SETTINGS,
    SEARCH_SETTINGS,
    SIGNATURE_SETTINGS,
    SQS_SOURCE_SETTINGS,
    SSL_SETTINGS,
    STREAM_PLANNED,
    STREAM_SINKS,
    STREAM_SOURCES,
    WEBHOOK_SETTINGS,
    compile_stream_config,
)
from .context import (  # noqa: F401
    MAGEML_FOLDERS,
    compare,
    write,
)
from .image import (  # noqa: F401
    ARM64_MATRIX_ENTRY,
    CRAN_KEY_URL,
    DEPLOY_FILES,
    R_PREPARE,
    RV_URL,
    RV_VERSION,
)
from .pipelines import (  # noqa: F401
    AFTER_RUN_WORDS,
    describe_trigger,
)
from .project import (  # noqa: F401
    capture,
)
from .requirements import (  # noqa: F401
    LAZY_IMPORTS,
    owner_key,
)
from .settings import (  # noqa: F401
    CLIENT_VARIABLES,
    CLOUD_SECRET_VAR_TEMPLATE,
    ENV_VAR_TEMPLATE,
    PROFILE_LITERAL,
    PROFILE_SETTING,
    READS_IO_CONFIG,
    READS_IO_CONFIG_FILE,
    SECRET_HINTS,
    SECRET_KEYS,
    SECRET_SETTINGS,
    SECRET_VAR_TEMPLATE,
    VARIABLE_MARK,
    compile_io_config,
)
from .stream_blocks import (  # noqa: F401
    JOIN_CONNECTION,
    LOOKUP_CONNECTION_SETTINGS,
    LOOKUP_MISSING,
    LOOKUP_SETTINGS,
    PATTERN_FIELDS,
    PATTERN_MEASURES,
    PATTERN_OPS,
    PATTERN_SETTINGS,
    PATTERN_STEP_SETTINGS,
    STREAM_SQL_REFERENCE,
    WINDOW_FUNCTIONS,
    WINDOW_TYPES,
)
