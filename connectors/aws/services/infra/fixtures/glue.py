import argparse
from uuid import UUID

parser = argparse.ArgumentParser()
parser.add_argument("--atlas_attempt", type=UUID, required=True)
args, _ = parser.parse_known_args()
print("Atlas Glue attempt", args.atlas_attempt, "sum", sum([2, 3, 5]))
