"""OCP matches "play ..." when only in-process MediaProviders are installed
(no OCP search skill registered its aliases)."""
import unittest

from ovos_bus_client.message import Message
from ovos_utils.fakebus import FakeBus

from ocp_pipeline.opm import OCPPipelineMatcher


class TestProvidersOnly(unittest.TestCase):
    def test_match_high_with_providers_and_no_skills(self):
        matcher = OCPPipelineMatcher(bus=FakeBus(), config={"legacy": True})
        matcher.skill_aliases.clear()
        matcher.media_providers = {"some-provider": object()}
        match = matcher.match_high(["play some jazz"], "en-US", Message("x"))
        self.assertIsNotNone(match)

    def test_no_match_without_providers_or_skills(self):
        matcher = OCPPipelineMatcher(bus=FakeBus(), config={"legacy": True})
        matcher.skill_aliases.clear()
        matcher.media_providers = {}
        self.assertIsNone(matcher.match_high(["play some jazz"], "en-US", Message("x")))
