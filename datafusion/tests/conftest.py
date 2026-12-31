import os
import sys

# Let tests import the app's modules (jobs/, pipeline_utils, ...) from /app
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
