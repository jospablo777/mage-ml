import os
from abc import abstractmethod
from dataclasses import dataclass, field
from typing import Dict, List

from mage_ai.data_preparation.models.project import Project
from mage_ai.services.compute.constants import (
    ComputeConnectionActionUUID,
    ComputeConnectionState,
    ComputeManagementApplicationTab,
)
from mage_ai.services.spark.constants import ComputeServiceUUID
from mage_ai.shared.enum import StrEnum
from mage_ai.shared.hash import merge_dict
from mage_ai.shared.models import BaseDataClass


@dataclass
class ErrorMessage(BaseDataClass):
    message: str
    variables: Dict = field(default_factory=dict)


@dataclass
class ConnectionCredential(BaseDataClass):
    uuid: str
    description: str = None
    error: ErrorMessage = None
    name: str = None
    required: bool = False
    valid: bool = False
    value: str = None

    def __post_init__(self):
        if self.error and isinstance(self.error, dict):
            self.error = ErrorMessage.load(**self.error)


class SetupStepStatus(StrEnum):
    COMPLETED = 'completed'
    ERROR = 'error'
    INCOMPLETE = 'incomplete'


@dataclass
class SetupStep(BaseDataClass):
    name: str
    uuid: str
    description: str = None
    error: ErrorMessage = None
    group: bool = False
    required: bool = True
    status: SetupStepStatus = None
    steps: List[SetupStepStatus] = field(default_factory=list)
    tab: ComputeManagementApplicationTab = None

    def __post_init__(self):
        if self.error and isinstance(self.error, dict):
            self.error = ErrorMessage.load(**self.error)

        if self.status and isinstance(self.status, str):
            self.status = SetupStepStatus(self.status)

        if self.steps and isinstance(self.steps, list):
            steps = []

            for step in self.steps:
                if isinstance(step, dict):
                    steps.append(SetupStep.load(**step))
                else:
                    steps.append(step)

            self.steps = steps

        if self.tab and isinstance(self.tab, str):
            self.tab = ComputeManagementApplicationTab(self.tab)

    def status_calculated(self) -> SetupStepStatus:
        if not hasattr(self, '_status_calculated'):
            self._status_calculated = None

        if self._status_calculated:
            return self._status_calculated

        if self.status:
            self._status_calculated = self.status
            return self._status_calculated

        if self.steps:
            if all([
                not step.required or SetupStepStatus.COMPLETED == step.status_calculated()
                for step in self.steps
            ]):
                self._status_calculated = SetupStepStatus.COMPLETED
            elif any([
                not step.required or SetupStepStatus.ERROR == step.status_calculated()
                for step in self.steps
            ]):
                self._status_calculated = SetupStepStatus.ERROR
            elif any([
                not step.required or SetupStepStatus.INCOMPLETE == step.status_calculated()
                for step in self.steps
            ]):
                self._status_calculated = SetupStepStatus.INCOMPLETE

        return self._status_calculated

    def to_dict(self, **kwargs) -> Dict:
        return merge_dict(super().to_dict(), dict(
            status_calculated=self.status_calculated(),
        ))


@dataclass
class ComputeConnectionAction(BaseDataClass):
    name: str
    uuid: ComputeConnectionActionUUID
    description: str = None

    def __post_init__(self):
        self.serialize_attribute_enum('uuid', ComputeConnectionActionUUID)


@dataclass
class ComputeConnection(SetupStep):
    actions: List[ComputeConnectionAction] = field(default_factory=list)
    attributes: Dict = field(default_factory=dict)
    connection: Dict = field(default_factory=dict)
    required: bool = False
    state: ComputeConnectionState = None
    steps: List[SetupStep] = field(default_factory=list)

    def __post_init__(self):
        super().__post_init__()
        self.serialize_attribute_classes('actions', ComputeConnectionAction)
        self.serialize_attribute_classes('steps', SetupStep)
        self.serialize_attribute_enum('state', ComputeConnectionState)


# What a new project's metadata.yaml has under emr_config: the template's instance types.
TEMPLATE_EMR_CONFIG = {
    'master_instance_type': 'r5.4xlarge',
    'slave_instance_type': 'r5.4xlarge',
}
# Where AWS credentials come from without asking the instance metadata service, which an
# off-AWS machine answers only after a timeout.
AWS_CREDENTIAL_VARIABLES = (
    'AWS_ACCESS_KEY_ID',
    'AWS_PROFILE',
    'AWS_WEB_IDENTITY_TOKEN_FILE',
    'AWS_CONTAINER_CREDENTIALS_RELATIVE_URI',
    'AWS_CONTAINER_CREDENTIALS_FULL_URI',
)


def emr_intended(emr_config: Dict) -> bool:
    """
    Whether the project means to run Spark on AWS EMR. Every new project's metadata.yaml has
    the template's emr_config, so with Spark on, every editor's status poll listed EMR
    clusters through boto3, about a second each time and with no AWS account (I-604). EMR is
    meant when emr_config says more than the template does, or AWS credentials are set.
    """
    if any(
        key not in TEMPLATE_EMR_CONFIG or TEMPLATE_EMR_CONFIG[key] != value
        for key, value in (emr_config or {}).items()
        if value is not None
    ):
        return True
    if any(os.getenv(name) for name in AWS_CREDENTIAL_VARIABLES):
        return True
    aws_dir = os.path.expanduser('~/.aws')
    return any(
        os.path.isfile(os.path.join(aws_dir, name)) for name in ('credentials', 'config')
    )


class ComputeService:
    service_uuid = ComputeServiceUUID.STANDALONE_CLUSTER

    def __init__(self, project: Project, with_clusters: bool = False):
        self.project = project
        self.with_clusters = with_clusters

    @classmethod
    def build(self, project: Project, with_clusters: bool = False):
        service_class = self

        if project and project.spark_config:
            if project.emr_config and emr_intended(project.emr_config):
                from mage_ai.services.compute.aws.models import AWSEMRComputeService

                service_class = AWSEMRComputeService

        return service_class(project=project, with_clusters=with_clusters)

    def to_dict(self, **kwargs) -> Dict:
        # The standalone service (no EMR) has none of these: its methods return None, and
        # iterating them failed the compute page's request on every project without EMR.
        result = dict(
            connection_credentials=[m.to_dict() for m in self.connection_credentials() or []],
            setup_steps=[m.to_dict() for m in self.setup_steps() or []],
            uuid=self.uuid,
        )

        if self.with_clusters:
            result['clusters'] = self.clusters_and_metadata() or {}

        return result

    @property
    def uuid(self) -> ComputeServiceUUID:
        return self.__class__.service_uuid

    @abstractmethod
    def active_cluster(self, **kwargs) -> Dict:
        pass

    @abstractmethod
    def activate_cluster(self, **kwargs) -> Dict:
        pass

    @abstractmethod
    def create_cluster(self, **kwargs) -> Dict:
        pass

    @abstractmethod
    def clusters_and_metadata(self, **kwargs) -> Dict:
        pass

    @abstractmethod
    def get_cluster_details(self, **kwargs) -> Dict:
        pass

    @abstractmethod
    def connection_credentials(self) -> List[ConnectionCredential]:
        pass

    @abstractmethod
    def compute_connections(self) -> List[ComputeConnection]:
        pass

    @abstractmethod
    def setup_steps(self) -> List[SetupStep]:
        pass

    @abstractmethod
    def terminate_clusters(self, cluster_ids: List[str]) -> None:
        pass

    @abstractmethod
    def update_cluster(self, cluster_id: str, payload: Dict) -> Dict:
        pass
