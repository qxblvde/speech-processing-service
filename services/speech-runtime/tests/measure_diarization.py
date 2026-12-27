"""Diagnostic DER/JER only; consumes Go runtime output, never a model reference hint."""
import argparse
import json
from pathlib import Path

from pyannote.core import Annotation, Segment, Timeline
from pyannote.metrics.diarization import DiarizationErrorRate,JaccardErrorRate


def main():
    parser=argparse.ArgumentParser()
    parser.add_argument("output",type=Path)
    parser.add_argument("fixtures",type=Path)
    args=parser.parse_args()
    fixtures={f["id"]:f for f in json.loads((args.fixtures/"manifest.json").read_text())["fixtures"]}
    records=[]
    for row in json.loads(args.output.read_text()):
        if not row["Fixture"].startswith("annotated:"):continue
        fid=row["Fixture"].split(":",1)[1];fixture=fixtures[fid]
        reference,hypothesis=Annotation(uri=fid),Annotation(uri=fid)
        for i,t in enumerate(fixture["reference"]):reference[Segment(t["start_us"]/1e6,t["end_us"]/1e6),str(i)]=t["speaker"]
        for i,t in enumerate(row["Result"]["Turns"]):hypothesis[Segment(t["start_us"]/1e6,t["end_us"]/1e6),str(i)]=t["RawSpeakerID"]
        uem=Timeline([Segment(0,fixture["duration_seconds"])],uri=fid)
        der,jer=DiarizationErrorRate(collar=0,skip_overlap=False),JaccardErrorRate(collar=0,skip_overlap=False)
        dc,jc=der.compute_components(reference,hypothesis,uem=uem),jer.compute_components(reference,hypothesis,uem=uem)
        records.append({"fixture":fid,"reference_speakers":len(reference.labels()),"found_speakers":len(hypothesis.labels()),"der":der.compute_metric(dc),"jer":jer.compute_metric(jc),"der_components":dc,"jer_components":jc,"seconds":row["Seconds"],"peak_rss_bytes":row["PeakRSS"]})
    print(json.dumps({"diagnostic_only":True,"collar":0,"skip_overlap":False,"records":records},indent=2))


if __name__=="__main__":main()
