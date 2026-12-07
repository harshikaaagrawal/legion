# Refusals of a release

Read this when `skill://legion-architect/references/decomposition.md`, "Adopting children", sends you here: `release_children` refused a child.

A release refused with a code in the list below writes nothing: release the rest again without the child it names.

- `CHILD_NOT_ADOPTABLE`: it runs or ran as a tree of its own.
  Leave it where it stands.

- `CHILD_IN_OTHER_TREE`: re-parent it back in Dispatch, or ask that tree's architect by a mention on its issue.

- `ISSUE_NOT_OWNED`: the issue is another architect's; send the move to the architect above you.

- `ISSUE_OF_ANOTHER_PROJECT`: the issue is of another Dispatch project, whose status this daemon does not write.
  Release the rest without it.

- `CHILD_UNDER_ACCEPTED_PARENT`: the daemon has already accepted an ancestor's head, the head its task's last step passed.
  Release again once it has closed, unless it is the tree's root.

A release refused with `ISSUE_CHANGED` names the child that changed in Dispatch after the daemon read it, and the children it wrote before that child.
Those writes stand.
Read the child again (`dispatch read --issue <KEY>`) and call `release_children` again with the same wave.
