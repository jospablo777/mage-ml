import functools

from mage_ai.settings import ENABLE_NEW_RELIC, NEW_RELIC_CONFIG_PATH

# New Relic is imported only when it is on: its agent and grpc cost the scheduler and every
# worker about 30 MB at start (TASKS O4).


def background_task(name: str, group: str):
    """newrelic.agent.background_task when New Relic is on; the function as it is otherwise."""
    def decorator(func):
        if not ENABLE_NEW_RELIC:
            return func
        import newrelic.agent

        return functools.wraps(func)(newrelic.agent.background_task(name=name, group=group)(func))
    return decorator


def initialize_new_relic():
    enable_new_relic = ENABLE_NEW_RELIC
    application = None
    if ENABLE_NEW_RELIC:
        import newrelic.agent

        try:
            newrelic.agent.initialize(NEW_RELIC_CONFIG_PATH)
            application = newrelic.agent.register_application(timeout=10)
        except newrelic.api.exceptions.ConfigurationError as error:
            print(f"Configuration error with new relic initialization. Disable "
                  f"new relic reporting. Message: {error}")
            enable_new_relic = False
        except Exception as error:
            print("Unexpected error with new relic initialization. Disable "
                  f"new relic reporting. Message: {error}")
            enable_new_relic = False
    return (enable_new_relic, application)
