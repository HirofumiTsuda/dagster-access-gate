# /// script
# requires-python = ">=3.11"
# dependencies = ["pillow"]
# ///
"""Make docs/demo/demo.gif from the compose example.

The commands are run for real against the example (so the output is what the gate said), and the
terminal is drawn with Pillow. Start the example first, then:

    uv run docs/demo/make_demo.py

It starts the example from scratch (down -v, then up), so that the record holds only what the demo did,
and stops it afterwards. Needs Docker, curl and jq.
"""

from __future__ import annotations

import subprocess
import textwrap
from pathlib import Path

from PIL import Image, ImageDraw, ImageFont

HERE = Path(__file__).parent
COMPOSE_DIR = HERE.parent.parent / "examples" / "compose"
OUT = HERE / "demo.gif"

PRELUDE = r"""
GATE=http://127.0.0.1:8080
token() { curl -s http://127.0.0.1:9000/token/$1; }
gql() { # the user $1 sends the GraphQL document $2
  curl -s -H "Authorization: Bearer $(token $1)" -H 'Content-Type: application/json' \
    -d "$(jq -n --arg q "$2" '{query: $q}')" $GATE/graphql; echo; }
"""

# (comment, command). Each command is shown as typed, and run for real.
SCENES = [
    ("a viewer can read", "gql viewer '{ version }'"),
    (
        "...but cannot reload the workspace",
        "gql viewer 'mutation { reloadWorkspace { __typename } }'",
    ),
    ("an editor can", "gql editor 'mutation { reloadWorkspace { __typename } }'"),
    ("no token, no entry", "curl -s -o /dev/null -w '%{http_code}\\n' $GATE/graphql"),
    (
        "a launcher starts a run of hello_job",
        (
            'gql launcher \'mutation { launchRun(executionParams: {selector: {repositoryLocationName: "job.py",'
            ' repositoryName: "__repository__", jobName: "hello_job"}, runConfigData: {}})'
            " { __typename ... on LaunchRunSuccess { run { runId } } } }' | jq -c .data.launchRun.run"
        ),
    ),
    (
        "who did it, to what, and the run it made: one line of the record",
        (
            "docker compose logs --no-log-prefix gate | grep '^{' |"
            " jq 'select(.operation==\"launchRun\") | {sub,role,operation,outcome,targets}'"
        ),
    ),
]

COLS, ROWS = 108, 19
FONT_SIZE = 14
FONT = ImageFont.truetype(
    "/usr/share/fonts/truetype/dejavu/DejaVuSansMono.ttf", FONT_SIZE
)
CELL_W = round(FONT.getlength("M"))
CELL_H = FONT_SIZE + 6
PAD = 16
W, H = COLS * CELL_W + 2 * PAD, ROWS * CELL_H + 2 * PAD

BG, FG, DIM = (22, 24, 31), (214, 218, 228), (118, 126, 148)
GREEN, RED, BLUE = (126, 211, 140), (240, 113, 120), (130, 170, 255)


def colour(line: str) -> tuple[int, int, int]:
    if (
        line.startswith(("Forbidden", "401"))
        or '"event_type":"refused"' in line
        or '"unauthenticated"' in line
    ):
        return RED
    if '"event_type":"mutation"' in line or line.startswith('{"data"'):
        return GREEN
    return FG


def render(lines: list[tuple[str, tuple[int, int, int]]]) -> Image.Image:
    img = Image.new("RGB", (W, H), BG)
    draw = ImageDraw.Draw(img)
    for row, (text, rgb) in enumerate(lines[-ROWS:]):
        draw.text((PAD, PAD + row * CELL_H), text[:COLS], font=FONT, fill=rgb)
    return img


def run(command: str) -> list[str]:
    done = subprocess.run(
        ["bash", "-c", PRELUDE + command],
        cwd=COMPOSE_DIR,
        capture_output=True,
        text=True,
        check=True,
    )
    return done.stdout.rstrip("\n").splitlines()


def compose(*args: str) -> None:
    subprocess.run(
        ["docker", "compose", *args], cwd=COMPOSE_DIR, check=True, capture_output=True
    )


def main() -> None:
    compose("down", "-v")
    compose("up", "--build", "--wait")
    try:
        record()
    finally:
        compose("down", "-v")


def record() -> None:
    frames: list[Image.Image] = []
    durations: list[int] = []
    lines: list[tuple[str, tuple[int, int, int]]] = []

    def snap(ms: int) -> None:
        frames.append(render(lines))
        durations.append(ms)

    snap(600)
    for comment, command in SCENES:
        output = run(command)
        lines.append((f"# {comment}", DIM))
        snap(500)
        wrapped = textwrap.wrap(
            command, COLS - 4, break_long_words=False, break_on_hyphens=False
        )
        prompted = [("$ " if k == 0 else "  ") + row for k, row in enumerate(wrapped)]
        total = sum(len(row) for row in wrapped)
        for n in range(0, total + 1, 4):
            left, partial = n, []
            for k, row in enumerate(wrapped):
                part = row[:left]
                left -= len(part)
                partial.append(("$ " if k == 0 else "  ") + part)
                if left <= 0:
                    break
            partial[-1] += "_" if n < total else ""
            lines.extend((row, BLUE) for row in partial)
            snap(45)
            del lines[len(lines) - len(partial) :]
        lines.extend((row, BLUE) for row in prompted)
        snap(500)
        for text in output:
            lines.append((text, colour(text)))
        snap(2200 if len(output) < 4 else 4500)
        lines.append(("", FG))
    durations[-1] = 5000

    frames[0].save(
        OUT,
        save_all=True,
        append_images=frames[1:],
        duration=durations,
        loop=0,
        optimize=True,
        disposal=1,
    )
    print(f"{OUT}: {OUT.stat().st_size / 1024:.0f} KiB, {len(frames)} frames, {W}x{H}")


if __name__ == "__main__":
    main()
