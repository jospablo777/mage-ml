from __future__ import annotations

import importlib
import inspect
from typing import Any, Coroutine, Dict, Optional, Tuple, Type, Union

import inflection

from mage_ai import settings
from mage_ai.api.errors import ApiError
from mage_ai.api.mixins.result_set import ResultSetMixIn
from mage_ai.api.resources.Resource import Resource
from mage_ai.api.resources.shared import collective_loaders
from mage_ai.api.result_set import ResultSet
from mage_ai.orchestration.db.errors import DoesNotExistError
from mage_ai.shared.hash import merge_dict


class BaseResource(Resource, ResultSetMixIn):
    collective_loader_attr = {}
    datetime_keys = []

    # Declared list of cookies names to be injected into the payload
    # - provide a list of cookie names in the subclassed resource
    # - payload keys are contructed as:
    #     mage_ai.api.operations.constants.COOKIE_PREFIX + <cookie_name>
    cookie_names = []
    model_class = None
    child_resource_attr = {}
    parent_models_attr = {}
    parent_resource_attr = {}

    # What a create needs, checked by the operation before the resource runs: each group
    # in create_requires needs one field with a value, and create_parents names the parent
    # resources a create is made under (POST /api/pipelines/:uuid/pipeline_schedules).
    # Without them a create failed inside on None and answered 500.
    create_requires: Tuple[Tuple[str, ...], ...] = ()
    create_parents: Tuple[str, ...] = ()
    # The parents a create may be made under when it names one (a create without a parent
    # is left to the resource); None for any. Under another parent the resource's policy
    # read the parent as a pipeline and answered 500 (Linux campaign, L-147).
    create_under: Optional[Tuple[str, ...]] = None
    # The parent resources a list is made under (GET /api/pipeline_schedules/:id/
    # pipeline_runs); None for any, () for none. A list reads its parent's model, which
    # another parent's model lacks: under another parent it answered 500 with a traceback.
    collection_parents: Optional[Tuple[str, ...]] = None
    # The same for one record (GET, PUT, DELETE /api/:parent/:id/:resource/:pk), which its
    # member reads its parent for: 18 records answered 500 under another parent.
    member_parents: Optional[Tuple[str, ...]] = None
    # The JSON shape of fields a create or update takes, for fields the code indexes or
    # copies: dict, list, or List[dict] / List[str]. A field of another shape is a 400; a
    # null is let through.
    payload_types: Dict[str, Any] = {}
    # Fields that, when a create or update sends them, cannot be null or blank.
    payload_nonempty: Tuple[str, ...] = ()
    # Fields that take one of a few values. Another value was stored, and the record then
    # failed to load (a pipeline of type "nonsense" answered 500 on every read).
    payload_choices: Dict[str, Tuple[str, ...]] = {}

    @classmethod
    def model_name(cls) -> str:
        return cls.__name__.replace('Resource', '')

    @classmethod
    def parser_class(cls):
        model_name = cls.model_name()
        module_name = f'mage_ai.api.parsers.{model_name}Parser'
        class_name = f'{model_name}Parser'

        try:
            return getattr(importlib.import_module(module_name), class_name)
        except ModuleNotFoundError:
            return None

    @classmethod
    def policy_class(cls):
        model_name = cls.model_name()
        return getattr(
            importlib.import_module('mage_ai.api.policies.{}Policy'.format(model_name)),
            '{}Policy'.format(model_name),
        )

    @classmethod
    def presenter_class(cls):
        model_name = cls.model_name()
        return getattr(
            importlib.import_module('mage_ai.api.presenters.{}Presenter'.format(model_name)),
            '{}Presenter'.format(model_name),
        )

    @classmethod
    def collective_loader(cls):
        if not cls.collective_loader_attr.get(cls.__name__):
            cls.collective_loader_attr[cls.__name__] = {}
        return cls.collective_loader_attr[cls.__name__]

    @classmethod
    def parent_models(cls):
        if not cls.parent_models_attr.get(cls.__name__):
            cls.parent_models_attr[cls.__name__] = {}
        return cls.parent_models_attr[cls.__name__]

    @classmethod
    def parent_resource(cls):
        if not cls.parent_resource_attr.get(cls.__name__):
            cls.parent_resource_attr[cls.__name__] = {}
        return cls.parent_resource_attr[cls.__name__]

    @classmethod
    def child_resources(cls):
        if not cls.child_resource_attr.get(cls.__name__):
            cls.child_resource_attr[cls.__name__] = {}
        return cls.child_resource_attr[cls.__name__]

    @classmethod
    def get_child_resource_class(cls, resource_name_plural: str) -> Optional[Type[BaseResource]]:
        return cls.child_resources().get(resource_name_plural)

    @classmethod
    def register_collective_loader(cls, key, **kwargs):
        cls.collective_loader()[key] = kwargs

    @classmethod
    def register_collective_loader_find(cls, resource_class, **kwargs):
        attribute = kwargs.get('attribute', resource_class.resource_name_singular())
        cls.register_collective_loader(
            attribute,
            load=collective_loaders.build_load(resource_class, attribute=attribute),
            select=collective_loaders.build_select_find('{}_id'.format(attribute)),
        )

    @classmethod
    def register_collective_loader_select(cls, resource_class, **kwargs):
        attribute = kwargs.get('attribute', resource_class.resource_name())
        cls.register_collective_loader(
            attribute,
            load=collective_loaders.build_load_select(
                cls, resource_class, attribute=cls.resource_name_singular()
            ),
            select=collective_loaders.build_select_filter(
                '{}_id'.format(cls.resource_name_singular())
            ),
        )

    @classmethod
    def register_parent_model(cls, key, value):
        cls.parent_models()[key] = value

    @classmethod
    def register_parent_models(cls, key_values):
        for key, value in key_values.items():
            cls.register_parent_model(key, value)

    @classmethod
    def register_parent_resource(cls, resource_class, **kwargs):
        column_name = kwargs.get(
            'column_name',
            '{}_id'.format(resource_class.resource_name_singular()),
        )
        cls.parent_resource()[column_name] = resource_class

    @classmethod
    def register_child_resource(
        cls, resource_name_plural: str, resource_class: BaseResource, **kwargs
    ):
        cls.child_resources()[resource_name_plural] = resource_class

    @classmethod
    def build_result_set(cls, arr, user, **kwargs) -> ResultSet:
        return ResultSet(
            [
                mod if issubclass(mod.__class__, BaseResource) else cls(mod, user, **kwargs)
                for mod in arr
            ],
        )

    @classmethod
    def collection(cls, query, meta, user, **kwargs):
        """
        Subclasses override this method
        """
        pass

    @classmethod
    def create(
        cls, payload, user, **kwargs
    ) -> Union['BaseResource', Coroutine[None, None, 'BaseResource']]:
        """
        Subclasses override this method
        """
        return cls(None, user, **kwargs)

    @classmethod
    def member(cls, pk, user, **kwargs):
        """
        Subclasses override this method
        """
        pass

    @classmethod
    def before_create(cls, payload, user, **kwargs):
        pass

    @classmethod
    async def process_create(
        cls,
        payload,
        user,
        **kwargs,
    ):
        cls.on_create_callback = None
        cls.on_create_failure_callback = None
        before_create = cls.before_create(payload, user, **kwargs)

        try:
            res = cls.create(
                payload,
                user,
                **merge_dict(
                    kwargs,
                    {
                        'before_create': before_create,
                    },
                ),
            )
            if res and inspect.isawaitable(res):
                res = await res

            if cls.on_create_callback:
                callback = cls.on_create_callback(resource=res)
                if callback and inspect.isawaitable(callback):
                    await callback

            return res
        except Exception as err:
            if cls.on_create_failure_callback:
                cls.on_create_failure_callback()

            raise err

    @classmethod
    async def process_collection(cls, query, meta, user, **kwargs):
        res = cls.collection(query, meta, user, **kwargs)
        if res and inspect.isawaitable(res):
            res = await res
        return res

    @classmethod
    async def process_member(cls, pk, user, **kwargs):
        try:
            res = cls.member(pk, user, **kwargs)
            if res and inspect.isawaitable(res):
                res = await res

            return res
        except DoesNotExistError as err:
            if settings.DEBUG:
                raise err
            else:
                error = dict(ApiError.RESOURCE_NOT_FOUND)
                raise ApiError(error)

    @classmethod
    def resource_name(cls):
        return inflection.pluralize(cls.resource_name_singular())

    @classmethod
    def resource_name_singular(cls):
        return inflection.underscore(cls.__name__.replace('Resource', '')).lower()

    @classmethod
    async def get_model(cls, pk, **kwargs) -> Optional[Any]:
        if cls.model_class:
            return cls.model_class.get_by_id(pk)

    def delete(self, **kwargs):
        """
        Subclasses override this method
        """
        pass

    def parent_model(self):
        return self.model_options.get('parent_model')

    async def process_delete(self, **kwargs):
        self.on_delete_callback = None
        self.on_delete_failure_callback = None

        try:
            res = self.delete(**kwargs)
            if res and inspect.isawaitable(res):
                res = await res

            if self.on_delete_callback:
                callback = self.on_delete_callback(resource=self)
                if callback and inspect.isawaitable(callback):
                    await callback

            return res
        except Exception as err:
            if self.on_delete_failure_callback:
                self.on_delete_failure_callback(resource=self)

            raise err

    async def process_update(self, payload, **kwargs):
        self.on_update_callback = None
        self.on_update_failure_callback = None

        try:
            res = self.update(payload, **kwargs)
            if res and inspect.isawaitable(res):
                res = await res

            if self.on_update_callback:
                callback = self.on_update_callback(resource=res)
                if callback and inspect.isawaitable(callback):
                    await callback

            return res
        except Exception as err:
            if self.on_update_failure_callback:
                self.on_update_failure_callback(resource=self)

            raise err

    def result_set(self) -> ResultSet:
        if self.__result_sets().get(self.__class__.__name__, None):
            return self.__result_sets()[self.__class__.__name__]
        elif not self.result_set_attr:
            if self.result_set_from_external is not None:
                self.result_set_attr = self.result_set_from_external
                if self not in self.result_set_attr:
                    self.result_set_attr.add_results([self])
            else:
                self.result_set_attr = ResultSet([self])
        return self.result_set_attr

    def update(self, payload, **kwargs):
        """
        Subclasses override this method
        """
        pass

    def collective_load_for_attribute(self, key):
        k_name = self.__class__.__name__
        if self.result_set().context and self.result_set().context.data:
            loaded = self.result_set().context.data.get(k_name, {}).get(key, None)
        else:
            loaded = None
        loader = self.__class__.collective_loader().get(key, None)
        if not loaded and loader:
            loaded = loader['load'](self)
            if loaded and not isinstance(loaded, ResultSet) and not isinstance(loaded, dict):
                loaded = ResultSet(loaded)
            if not self.result_set().context.data.get(k_name):
                self.result_set().context.data[k_name] = {}
            self.result_set().context.data[k_name][key] = loaded
        return loaded

    def __result_sets(self):
        return self.model_options.get('result_sets', {})

    def __getattr__(self, name):
        def _missing(*args, **kwargs):
            loader = self.__class__.collective_loader().get(name, None)
            if loader:
                arr = self.collective_load_for_attribute(name)
                if loader['select']:
                    val = loader['select'](self, arr)
                else:
                    val = arr
            else:
                val = getattr(self.model, name)

            # This turns functions into attributes
            # if callable(val):
            #     breakpoint()
            #     return val(*args, **kwargs)
            # else:
            #     return val

            return val

        return _missing()
