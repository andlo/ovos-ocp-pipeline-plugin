"""Results with an installed stream extractor's prefix ("news//...") pass the
filter, with the extractor ids as available_extractors() lists them."""
import unittest
from unittest.mock import patch

from ovos_bus_client.message import Message
from ovos_utils.fakebus import FakeBus
from ovos_utils.ocp import MediaType, PlaybackType, dict2entry

from ocp_pipeline import opm


class TestSEIFilter(unittest.TestCase):
    def test_sei_results_are_kept(self):
        with patch.object(opm, "available_extractors",
                          return_value=["/", "http:", "https:", "file:", "news//"]):
            matcher = opm.OCPPipelineMatcher(bus=FakeBus(), config={"legacy": True})
            results = [dict2entry({"uri": uri, "title": "x", "media_type": MediaType.NEWS,
                                   "playback": PlaybackType.AUDIO, "match_confidence": 90,
                                   "skill_id": "t"})
                       for uri in ("news//https://example.com/feed", "https://example.com/a.mp3",
                                   "youtube//https://example.com/v")]
            kept = matcher.filter_results(results, "play the news", "en-US", MediaType.NEWS,
                                          message=Message("x"))
        self.assertEqual([r.uri for r in kept],
                         ["news//https://example.com/feed", "https://example.com/a.mp3"])
