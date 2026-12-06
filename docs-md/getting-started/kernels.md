# Python kernels

*Configure Python kernel execution in the pipeline editor.*

1. [Python3](#python3)
1. [Restart kernel](#restart-kernel)

## Python3 kernel <a name="python3"></a>

Python3 is the default kernel. You can prototype and transform small to medium
size datasets with this kernel. Pipelines built with this kernel can be executed
in Python environments.

## Restart kernel

If your block execution is hanging in the notebook and no block output is
printed, you can try interrupting the block execution and restarting the kernel.
You can find the "Interrupt kernel" and "Restart kernel" buttons in the "Run" menu at
the top of the notebook. Wait for the interrupted block to show `KeyboardInterrupt`
before you run the next one: as in Jupyter, the kernel drops the blocks run while another
was still running once it stops with an error, and each says `Not run: the kernel dropped
this run`.

When a block ends its kernel (the system stops it for using too much memory, a library
written in C crashes, or the code calls `os._exit`), the block stops with an error saying
so, for example `The kernel stopped while load_orders ran: it was killed (signal 9), most
often for using more memory than the machine has`, and MageML starts a new kernel within
a second or two. Run the block again; variables earlier blocks left in memory are gone, so
run them first if the block reads them.
