<h1 align="center" style="border-bottom: none;"> gpsdio-segment </h1>

<p align="center">
  <a href="https://github.com/GlobalFishingWatch/gpsdio-segment/actions/workflows/ci.yaml">
    <img alt="CI" src="https://github.com/GlobalFishingWatch/gpsdio-segment/actions/workflows/ci.yaml/badge.svg"/>
  </a>
  <a>
    <img alt="Python versions" src="https://img.shields.io/badge/python-3.11%20%7C%203.12%20%7C%203.13%20%7C%203.14-blue">
  </a>
  <a>
    <img alt="Last release" src="https://img.shields.io/github/v/release/GlobalFishingWatch/gpsdio-segment">
  </a>
</p>

Segments a stream of positional AIS (or VMS) messages into continuous tracks.

[GitHub Flow]: https://githubflow.github.io
[How to Write a Git Commit Message]: https://cbea.ms/git-commit/
[Semantic Versioning]: https://semver.org
[uv]: https://docs.astral.sh/uv/

[pyproject.toml]: pyproject.toml
[release.yaml]: .github/workflows/release.yaml

[pipe-segment]: https://github.com/GlobalFishingWatch/pipe-segment
[matcher.py]: src/gpsdio_segment/matcher.py
[msg_processor.py]: src/gpsdio_segment/msg_processor.py
[segmenter.py]: src/gpsdio_segment/segmenter.py

## Introduction

<div align="justify">

Some ships using AIS broadcast the same identifier (MMSI), so it is not possible to tell directly
which points belong to which ship. In addition, timing noise in satellite clocks and bit noise in
the received signals can displace points, or whole portions of a track, in time or space.

To deal with this, the segmenter keeps a set of *open segments*. For each one it remembers the last
point (latitude, longitude, course, speed and timestamp). For each new message it projects the
position of every open segment using the reported course and speed, and decides whether the message
can plausibly continue one of them, should start a new segment, or is noise. It also decides
whether any open segment should be closed.

The package has no runtime dependencies. It is used by [pipe-segment] to build the segments of the
GFW pipeline.

## How it works

The following diagram shows how a message moves through the segmenter:

![Diagram for how a message moves through the segmenter](https://raw.githubusercontent.com/GlobalFishingWatch/gpsdio-segment/main/assets/gpsdio-segment-message-processing.png)

For details, see:

- [msg_processor.py]: classifies each message (position, info only or bad), and attaches to
  each position message the identities and destinations broadcast around the same time.
- [matcher.py]: decides which open segment a position message belongs to (`compute_best`).
- [segmenter.py]: the `Segmenter` itself, which opens, extends and closes the segments.

## Installation

```shell
pip install gpsdio-segment
```

## Usage

Messages are dictionaries with at least `ssvid`, `type`, `timestamp` (timezone-aware, in UTC),
`lat`, `lon`, `speed` and `course`.

```python
from datetime import datetime, timedelta

import pytz

from gpsdio_segment.segmenter import Segmenter

start = datetime(2021, 1, 1, tzinfo=pytz.UTC)
messages = [
    {
        "msgid": str(i),
        "ssvid": "123456789",
        "type": "AIS.1",
        "timestamp": start + timedelta(minutes=10 * i),
        "lat": 10.0 + 0.01 * i,
        "lon": 20.0,
        "speed": 6.0,
        "course": 0.0,
    }
    for i in range(5)
]

for segment in Segmenter(messages):
    print(segment.id, len(segment.msgs), segment.noise)
```

Each item is a segment with the messages it contains. Besides regular segments, the segmenter
yields noise segments (`BadSegment`, `DiscardedSegment`, `InfoSegment`) for the messages it does
not use for tracks.

## How to Contribute

### Preparing the environment

First, clone the repository.
```shell
git clone https://github.com/GlobalFishingWatch/gpsdio-segment.git
cd gpsdio-segment
```

Create a virtual environment with [uv] and install the package in editable mode with the test
dependencies:
```shell
uv venv
source .venv/bin/activate
uv pip install -e ".[test]"
```

Make sure you can run the unit tests:
```shell
pytest
```

### Development Workflow

Regarding the git workflow, we follow [GitHub Flow].

Try to write good commit messages. See [How to Write a Git Commit Message] guide for details.

### How to Release

Creating a tag will automatically trigger a GitHub Action ([release.yaml]) to publish the package to
PyPI and to create the GitHub release, with automatically generated release notes.
The tag must match the version declared in [pyproject.toml]; this will be validated by the action.
The tag name must follow the format `vX.Y.Z`.

</div>

> [!NOTE]
In this context, **X**, **Y** and **Z** refer to **MAJOR**, **MINOR** and **PATCH** of [Semantic Versioning].
