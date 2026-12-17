"""Engine execution behavior with an injected driver."""
from support import Fixture, ScriptDriver

from mizu.runtime import Engine


class EngineExecutionTests(Fixture):
    def test_injected_driver_is_resolved_without_a_registry_lookup(self):
        driver = ScriptDriver()
        engine = Engine(self.config, driver=driver)
        self.assertIs(engine.resolve(None), driver)
        self.assertEqual(engine._drivers, {})
        for name in ("_execute", "_dispatch"):
            self.assertTrue(callable(getattr(engine, name)))
