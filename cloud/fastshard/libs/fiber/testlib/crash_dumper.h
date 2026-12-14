#pragma once

namespace NCloud::NFastShard {

////////////////////////////////////////////////////////////////////////////////

/**
 * Installs the silk crash dumper (see silk::installCrashDumper): on a crash
 * signal or SIGQUIT it attaches gdb to the process and prints the backtraces
 * of all the threads and the silk fiber list. Points the dumper at the gdb
 * scripts in the source tree unless SILK_CRASH_DUMPER_SCRIPT_DIR is set.
 * CRASH_DUMPER_GDB names a gdb executable to use instead of the one on PATH.
 *
 * Must be called before silk is initialized: the dumper process is forked
 * here, and it has to be forked while the process is single-threaded.
 * Repeated calls do nothing. In stub builds the call does nothing.
 */
void InstallCrashDumper();

}   // namespace NCloud::NFastShard
