import gc
from pathlib import Path
import sys
import tempfile
from types import SimpleNamespace as NS
import unittest
from unittest.mock import patch
import weakref

sys.path.insert(0,str(Path(__file__).resolve().parents[1]))
import numpy as np
from asr import InvalidOutput
from audio import InvalidAudio
from diarization import diarize
from test_asr import wav


class DiarizationTests(unittest.TestCase):
    def setUp(self):
        # These are adapter/contract tests, not native tensor/model tests. Keep
        # ordinary CI independent of Torch/CUDA and use the real runtime opt-in.
        tensor = NS(from_numpy=lambda value: NS(unsqueeze=lambda dim: np.expand_dims(value, dim)))
        fake = patch.dict(sys.modules, {"torch": tensor})
        fake.start()
        self.addCleanup(fake.stop)

    def run_case(self,turns,request_extra=None,training=False):
        with tempfile.TemporaryDirectory() as tmp:
            path=Path(tmp)/"source"
            wav(path,samples=[0]*32000)
            audio={"Path":str(path),"DurationUS":2_000_000,"SampleRate":16000,"Channels":1,"BitsPerSample":16}
            centroid=np.ones((2,4))
            outputs=[]
            class Pipeline:
                def __call__(self,source):
                    self.source=source
                    self.calls+=1
                    output=NS(speaker_diarization=NS(itertracks=lambda **_:iter((NS(start=s,end=e),None,label) for s,e,label in turns)),speaker_embeddings=centroid)
                    outputs.append(weakref.ref(output)) if hasattr(output,"__weakref__") else None
                    return output
            pipeline=Pipeline();pipeline.training=training;pipeline.calls=0
            result=diarize(pipeline,{"audio":audio,**(request_extra or {})})
            self.assertEqual(pipeline.calls,1)
            self.assertEqual(pipeline.source,{})
            np.testing.assert_array_equal(centroid,np.zeros((2,4)))
            return result

    def test_overlap_returning_short_turn_and_crop(self):
        result=self.run_case([(-.01,.5,"a"),(.2,.6,"b"),(1.5,1.51,"a"),(1.9,2.01,"b")])
        self.assertEqual([t["RawSpeakerID"] for t in result["turns"]],["a","b","a","b"])
        self.assertEqual(result["turns"][0]["start_us"],0)
        self.assertEqual(result["turns"][-1]["end_us"],2_000_000)
        self.assertEqual(result["turns"][2]["end_us"]-result["turns"][2]["start_us"],10000)
        self.assertNotIn("embeddings",result)

    def test_silence_and_invalid_turns(self):
        self.assertEqual(self.run_case([])["state"],"no_speech")
        for turn in [(0,0,"a"),(2.1,3,"a"),(float("nan"),1,"a"),(0,1,"")]:
            with self.subTest(turn=turn),self.assertRaises(InvalidOutput):
                self.run_case([turn])

    def test_all_arbitrary_hints_rejected_and_training_forbidden(self):
        for extra in ({"num_speakers":3},{"min_speakers":3},{"speaker_count":4},{"trusted":True}):
            with self.assertRaises(InvalidAudio):
                self.run_case([],extra)
        with self.assertRaises(RuntimeError):
            self.run_case([],training=True)

    def test_full_recording_not_asr_windows(self):
        class FakeWave:
            duration_us=7_200_000_000;rate=16000;channels=1;bits=16
            def __init__(self,_):pass
            def normalized(self,start,end,max_frames):
                self.assertion=(start,end,max_frames)
                return np.zeros(1,dtype=np.float32)
        calls=[]
        class Pipeline:
            training=False
            def __call__(self,source):
                calls.append(1)
                return NS(speaker_diarization=NS(itertracks=lambda **_:iter([(NS(start=1,end=2),None,"a"),(NS(start=900,end=901),None,"a")])),speaker_embeddings=None)
        with patch("diarization.Wave",FakeWave):
            result=diarize(Pipeline(),{"audio":{"Path":"fake","DurationUS":7_200_000_000,"SampleRate":16000,"Channels":1,"BitsPerSample":16,"Windows":["ignored ASR partition"]}})
        self.assertEqual(len(calls),1)
        self.assertEqual({t["RawSpeakerID"] for t in result["turns"]},{"a"})
        self.assertEqual(result["turns"][-1]["start_us"],900_000_000)


if __name__=="__main__":unittest.main()
