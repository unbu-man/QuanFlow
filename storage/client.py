"""Command line for the three local storage nodes."""
import argparse
import time
from storage.manager import Storage, Unavailable


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--trace", action="store_true")
    commands = parser.add_subparsers(dest="action", required=True)
    put = commands.add_parser("put")
    put.add_argument("path")
    put.add_argument("--size", type=int, default=16384)
    get = commands.add_parser("get")
    get.add_argument("name")
    get.add_argument("destination")
    commands.add_parser("list")
    commands.add_parser("repair")
    commands.add_parser("watch")
    args = parser.parse_args()
    store = Storage(trace=args.trace)
    if args.action == "put":
        record = store.put(args.path, args.size)
        print("Saved", record["size"], "bytes in", len(record["chunks"]), "chunks")
    elif args.action == "get":
        store.get(args.name, args.destination)
        print("Verified and saved", args.destination)
    elif args.action == "list":
        for name, info in store.load().items():
            print(name, info["size"], "bytes,", len(info["chunks"]), "chunks")
    else:
        while True:
            copies, problems = store.repair()
            print("Copies repaired:", copies, flush=True)
            for issue in problems:
                print(issue, flush=True)
            if args.action != "watch":
                return int(bool(problems))
            time.sleep(10)
    return 0


if __name__ == "__main__":
    try:
        raise SystemExit(main())
    except (OSError, ValueError, Unavailable) as error:
        raise SystemExit(f"Storage error: {error}")
    except KeyboardInterrupt:
        pass
