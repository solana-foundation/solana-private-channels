"""Splits ssh args the way a shell does (filter `pc_shlex_split`), as Ansible parses
ansible_ssh_common_args, so a quoted ProxyCommand stays one argument."""
import shlex


def pc_shlex_split(value):
    return shlex.split(value or '')


class FilterModule(object):
    def filters(self):
        return {'pc_shlex_split': pc_shlex_split}
