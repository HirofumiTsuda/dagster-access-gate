# The demo GIF

`demo.gif` is the animation at the top of the main README. It is made from the Compose example, with the real
output of the gate (it ends with the record of a launched run, run id included): `make_demo.py` runs each command against the example and draws the terminal with Pillow.

```bash
uv run docs/demo/make_demo.py
```

It needs Docker, `curl` and `jq`. It starts the example from scratch (`docker compose down -v`, then `up --build
--wait`) so that the record holds only what the demo did, and stops it afterwards. Only the users of the mock
identity provider appear in it. To change what it shows, edit `SCENES` in the script.
