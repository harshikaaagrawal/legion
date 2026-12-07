"""The inputs of //:inputs_test. bazel-capture's variants change one value at a time."""

# The test's arguments.
ARGS = ["--mode=a"]

# The file the runfiles symlink mapped.txt points at: link_a.txt or link_b.txt, which hold the
# same bytes, so only the mapping differs.
LINK_TARGET = "link_a.txt"

# The target of the unresolved symlink dangling.
SYMLINK_TARGET = "target-a"

# The files of the data directory datadir.
TREE_FILES = ["one.txt"]

# Whether the empty directory emptydir is in the test's data.
EMPTY_DIRECTORY = False

# Whether the empty file empty.txt is in the test's data.
EMPTY_FILE = False

# The test's exec_properties, which Bazel gives its spawn as platform properties.
EXEC_PROPERTIES = {"capture-variant": "a"}
