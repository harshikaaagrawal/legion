"""Rules of the capture workspace that make each kind of typed input the compact log records."""

def _runfiles_link_impl(ctx):
    return [DefaultInfo(runfiles = ctx.runfiles(symlinks = {ctx.attr.link: ctx.file.target}))]

# A runfiles symlink: <workspace>/<link> in the runfiles tree points at target.
runfiles_link = rule(
    implementation = _runfiles_link_impl,
    attrs = {
        "link": attr.string(mandatory = True),
        "target": attr.label(allow_single_file = True, mandatory = True),
    },
)

def _unresolved_link_impl(ctx):
    out = ctx.actions.declare_symlink(ctx.label.name)
    ctx.actions.symlink(output = out, target_path = ctx.attr.target_path)
    return [DefaultInfo(files = depset([out]), runfiles = ctx.runfiles(files = [out]))]

# An unresolved symlink to target_path.
unresolved_link = rule(
    implementation = _unresolved_link_impl,
    attrs = {"target_path": attr.string(mandatory = True)},
)

def _tree_impl(ctx):
    out = ctx.actions.declare_directory(ctx.label.name)
    command = "mkdir -p " + out.path + "".join([" && echo {f} > {d}/{f}".format(f = f, d = out.path) for f in ctx.attr.files])
    ctx.actions.run_shell(outputs = [out], command = command)
    return [DefaultInfo(files = depset([out]), runfiles = ctx.runfiles(files = [out]))]

# A directory (tree artifact) holding one line per name in files; empty for no files.
tree = rule(
    implementation = _tree_impl,
    attrs = {"files": attr.string_list()},
)
