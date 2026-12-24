# Storage lab • run these commands from the project root

Start with one file and three Python processes on your computer. Each server owns its own folder. Your client sends chunks through HTTP and keeps a map of where they went.

## Run the working example

Unzip the download once. In Terminal, open the project root, one level above this README.

```bash
cd ~/Downloads/QuanFlow_Platform
python3 -m storage.demo
```

Use macOS or Linux with Python 3.9 or newer. The demo needs no packages, accounts or internet. It starts three servers on free local ports and removes its temporary data when finished.

Look for these lines.

```text
PASS: restored file matches the original byte for byte.
PASS: second repair needed zero copies.
PASS: C alone supplied the verified file after repair.
```

Why can C do that? Initially, A and B hold the first piece, B and C hold the second, and C and A hold the last. We shut B down. The client reads the first piece from A and copies it to C. Only after that repair does C have all three pieces.

## Change something yourself

Run `python3 -m storage.chunks`. Open that file and find `choose_nodes(i)`. Work out which two nodes receive chunk 3. Now change the example chunk size from 4 to 3 in the last two lines and run it again. Check your prediction.

To see the same change across actual servers, change the sample size at the end of `demo.py` from 4 to 3. Run the demo again. Your ten bytes should come back exactly the same even though there are now four chunks.

## Keep files after the demo

Open four Terminal tabs. In each tab, go to this same folder. Start one server per tab and leave it running.

| Tab | Command |
|---|---|
| 1 | `python3 -m storage.node A 8001` |
| 2 | `python3 -m storage.node B 8002` |
| 3 | `python3 -m storage.node C 8003` |

In tab 4, type these commands.

```bash
python3 -m storage.client put storage/sample.txt --size 4
python3 -m storage.client list
cat .qf/index.json
```

The index shows chunk IDs, lengths, checksums and locations. Stop B with Control+C in tab 2. Go back to tab 4.

```bash
python3 -m storage.client --trace get sample.txt restored.txt
cmp storage/sample.txt restored.txt && echo "PASS"
python3 -m storage.client --trace repair
python3 -m storage.client repair
```

Expect two copies repaired, then zero. To run checks automatically every ten seconds, start `python3 -m storage.client --trace watch` and stop it with Control+C. Restart B before your next upload. This version requires both selected servers to confirm each upload.

The servers keep files inside `.qf/A`, `.qf/B` and `.qf/C`. Only the client uses `.qf/index.json`. The demo uses a separate temporary folder. Do not expect demo files to appear in the persistent index.

**If a download name already exists**, choose a fresh name. The client refuses to overwrite a local file. Uploading a new file with the same base name replaces the index entry only after the new upload finishes. Old and interrupted chunks can remain on disk. There is no automatic garbage collection.

## Try a real file

You can run `python3 -m storage.demo /path/to/your/file.zip` with any small test ZIP. To reproduce the Bitcoin example, run these commands once in a new folder containing the source files and no existing file with the same name.

```bash
file=BTCUSDT-1m-2025-01-01.zip
base=https://data.binance.vision/data/spot/daily/klines/BTCUSDT/1m
curl -fSL "$base/$file" -o "$file"
curl -fSL "$base/$file.CHECKSUM" -o "$file.CHECKSUM"
shasum -a 256 -c "$file.CHECKSUM" && python3 -m storage.demo "$file"
```

The ZIP download needs internet access. The demo never extracts the file. For the persistent version, use `python3 -m storage.client put "$file"` and `python3 -m storage.client get "$file" restored.zip` with your manual servers running.

## Read the source as you build

| Question | Start here | Reference |
|---|---|---|
| How do ten bytes become pieces? | `chunks.py` → `split` | [Python file I/O](https://docs.python.org/3/tutorial/inputoutput.html#reading-and-writing-files) |
| Which copies go where? | `chunks.py` → `choose_nodes`, then `manager.py` → `put` | [Save a map with JSON](https://docs.python.org/3/library/json.html) |
| How does a node receive bytes? | `node.py` → `do_PUT` and `do_GET` | [Python HTTP server](https://docs.python.org/3/library/http.server.html) |
| How does the client talk to a node? | `network.py` → `request` | [Python HTTP client](https://docs.python.org/3/library/http.client.html) |
| How do we find a damaged copy? | `network.py` → `read` | [File digests](https://docs.python.org/3/library/hashlib.html) |
| How do we read or repair a damaged file? | `manager.py` → `get` and `repair` | [HDFS design for comparison](https://hadoop.apache.org/docs/stable/hadoop-project-dist/hadoop-hdfs/HdfsDesign.html) |
| What happens if a write stops halfway? | `disk.py` → `atomic_file` | [Python os.replace](https://docs.python.org/3/library/os.html#os.replace) |
| How can I prove it works? | `test_storage.py` | [Python unittest](https://docs.python.org/3/library/unittest.html) |

Run the ten storage tests with `python3 -m unittest -v storage.test_storage`. The tests launch their own servers. They use temporary files and can run while your manual nodes are active.

## Optional lab on three computers

Use only machines you control with trusted user accounts. The HTTP server is a teaching server without authentication. Keep it bound to localhost. Do not expose its ports on a public network.

For a private lab with SSH access already configured, distribute the source folder to three hosts. Run A on the first host, B on the second and C on the third, using the commands above. Keep the client and index on your Mac. Use a fresh project folder and stop any local nodes on ports 8001–8003 first. Check each host identity through your normal SSH setup. In three local tabs, replace the sample login names below with your own.

```bash
ssh -N -o ExitOnForwardFailure=yes -L 127.0.0.1:8001:127.0.0.1:8001 user@host-a
ssh -N -o ExitOnForwardFailure=yes -L 127.0.0.1:8002:127.0.0.1:8002 user@host-b
ssh -N -o ExitOnForwardFailure=yes -L 127.0.0.1:8003:127.0.0.1:8003 user@host-c
```

Each [SSH tunnel](https://man.openbsd.org/ssh.1) connects a local port to the corresponding remote node. Run the manual client commands from the Mac. Stop B on its own host, repeat the download, and compare the bytes. The demo always starts local servers, so use the manual client for this exercise. The three-host procedure has not been tested here.

## Limits

The local demo tests process failure. One laptop still shares one disk and one power supply. Keep independent backups of your originals and index. This lab has one client index, a local writer lock, no distributed consensus, no encryption at rest and no automatic redistribution when a node comes back. A repair only uses copies currently listed in the index. It cannot recover a chunk if every listed copy is gone. Use disposable test files.
