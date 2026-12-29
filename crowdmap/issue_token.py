"""Issue a dev bearer token:  python -m crowdmap.issue_token v1   |   python -m crowdmap.issue_token --admin"""
import os
import sys

from .auth import TokenAuthority

if __name__ == "__main__":
    ta = TokenAuthority(os.environ.get("CROWDMAP_SECRET", "dev-secret-change-me").encode())
    arg = sys.argv[1] if len(sys.argv) > 1 else "v1"
    print(ta.issue_admin() if arg == "--admin" else ta.issue(arg))
