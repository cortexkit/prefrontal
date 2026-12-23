# Recorded examples

Each folder holds recorded requests, replies or events of one contract. Tests here and in other CortexKit programs replay the same files, so two programs can't read a contract in different ways. Most folders have a `SHA256SUMS` file, which shows whether a sample was changed after it was recorded.

Prefrontal records the samples of its own operations. Names, ids and times in those are invented.

Other folders are copies from the CortexKit program that produces the data, for example Broca, Thalamus, Fusiform, Entorhinal or Wernicke. The folder's `README.md`, or the `.provenance.md` file beside it, names the producer. These files stay as the producer recorded them. Their own README files came along too, so links in them can point to files that exist only in the producer's repository. A list copied from another program, such as `SHA256SUMS`, can also name files that weren't taken over. Some folders are read only by the tests of other CortexKit programs, not by tests here.

The four `fusiform-served-*` folders come from Fusiform, the model catalog. They carry the names and list prices of real public models and plans as of the recording, with links to the vendors' price pages. Don't use them as current prices.
