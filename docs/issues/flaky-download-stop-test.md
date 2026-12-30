# The test of stopping a download fails now and then

**Severity:** low, blocks a push until it's tried again

`test_download_stops_the_script_when_closed` in `tests/test_photos.py` failed once in the pre-push tests, and once in 36 runs on its own. The file `terminated`, which the fake script creates when it gets SIGTERM, was missing after `results.close()`. The cause isn't known. It may be in the shell script of the test, or in how `_run()` in `src/cindy/photos.py` stops the script.

## Proposed fix

Find out how the script ended in a failed run, e.g. log its exit code and stderr, before changing the test. Then run it at least 200 times.
