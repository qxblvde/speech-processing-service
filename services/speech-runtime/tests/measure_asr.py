"""Regenerate synthetic diagnostic table from opt-in Go runner output.

No benchmark acceptance credit. References are the .04 macOS TTS source text.
WER/CER normalize Unicode words to lowercase and discard punctuation; CER uses
the normalized text including single inter-word spaces. Silence is not divided
by a zero reference; any hallucinated words are counted separately.
"""
import argparse
import hashlib
import json
from pathlib import Path
import re


REFERENCES = {
    "ru": "Здравствуйте. Это локальная проверка распознавания русской речи.",
    "en": "Hello. This is a local DictAI speech recognition test.",
    "mixed": "Сегодня мы проверяем локальный сервис and then switch to English for DictAI version three.",
    "silence": "",
    "boundary": "Hello. This is a local DictAI speech recognition test.",
}


def distance(reference, hypothesis):
    previous = list(range(len(hypothesis)+1))
    for i, left in enumerate(reference, 1):
        current = [i]
        for j, right in enumerate(hypothesis, 1):
            current.append(min(current[-1]+1, previous[j]+1, previous[j-1]+(left != right)))
        previous = current
    return previous[-1]


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("output", type=Path)
    parser.add_argument("fixtures", type=Path)
    args = parser.parse_args()
    print("| Fixture | WER | CER | Seconds | RTF | Worker lifetime peak RSS bytes |")
    print("|---|---:|---:|---:|---:|---:|")
    for row in json.loads(args.output.read_text()):
        reference = re.findall(r"\w+", REFERENCES[row["fixture"]].lower())
        text = "".join(s["Text"] for s in row["result"]["Output"]["Segments"])
        hypothesis = re.findall(r"\w+", text.lower())
        wer = distance(reference, hypothesis)/len(reference) if reference else None
        rc, hc = " ".join(reference), " ".join(hypothesis)
        cer = distance(rc, hc)/len(rc) if rc else None
        scores = f"{wer:.6f} | {cer:.6f}" if reference else f"n/a ({len(hypothesis)} hallucinated words) | n/a"
        print(f"| {row['fixture']} | {scores} | {row['seconds']:.6f} | {row['rtf']:.6f} | {row['peak_rss_bytes']} |")
        if "audio_sha256" in row:
            digest = row["audio_sha256"]
        else:
            with (args.fixtures/(row["fixture"]+".wav")).open("rb") as source:
                digest = hashlib.file_digest(source, "sha256").hexdigest()
        print(f"<!-- {row['fixture']} audio SHA-256 {digest} -->")


if __name__ == "__main__":
    main()
