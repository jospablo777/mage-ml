"""
One way to name the project in every command (F-31): as the first argument, with
`--project`/`-p`, or not at all inside the project's folder. Commands took it in three ways:
a required argument, an optional one, or only `--project`, and `mage storage show .` failed
with "Got unexpected extra argument(s) (.)".

The words are put in the form the command declares before click parses them. The Rust front
end does the same for the commands it answers (rust/mageml_cli/src/args.rs, place_project).
"""
import os
from typing import Any, List, Optional, Tuple

NAMES = ('project_path', 'project')
FLAGS = ('--project', '-p')


def _is(parameter, kind: str) -> bool:
    # Not isinstance: Typer carries its own copy of click, whose classes are not click's.
    return parameter.param_type_name == kind


def is_project(word: str) -> bool:
    return os.path.isfile(os.path.join(word, 'metadata.yaml'))


def names_folder(word: str) -> bool:
    """Whether the word can only be the project: ., .., a project's folder or a path."""
    return word in ('.', '..') or is_project(word) or (os.sep in word and os.path.isdir(word))


def _split(command: Any, words: List[str]) -> Optional[Tuple[List[int], bool]]:
    """The places of the arguments among the words, and whether the project's option was
    given; None when click has to say what is wrong with the options."""
    options = {name: p for p in command.params if _is(p, 'option')
               for name in (*p.opts, *p.secondary_opts)}
    places, given, index = [], False, 0
    while index < len(words):
        word = words[index]
        if word == '--':
            return places + list(range(index + 1, len(words))), given
        if word.startswith('-') and len(word) > 1:
            name, _, inline = word.partition('=')
            option = options.get(name)
            if option is None and name not in FLAGS:
                return None
            # -p is another option in some commands.
            given = given or option is None or '--project' in option.opts
            flag = option is not None and (option.is_flag or option.count)
            if not flag and not inline and '=' not in word:
                index += option.nargs if option is not None else 1
        else:
            places.append(index)
        index += 1
    return places, given


def _take_option(command: Any, words: List[str]) -> Tuple[List[str], Optional[str]]:
    """The words without --project, and its value."""
    own = {name for p in command.params if _is(p, 'option') for name in p.opts}
    flags = [name for name in FLAGS if name not in own]
    kept, value, index = [], None, 0
    while index < len(words):
        name, separator, inline = words[index].partition('=')
        if words[index] == '--':
            return kept + words[index:], value
        if name in flags and separator:
            value = inline
        elif name in flags and index + 1 < len(words):
            index += 1
            value = words[index]
        else:
            kept.append(words[index])
        index += 1
    return kept, value


def place_project(command: Any, words: List[str]) -> List[str]:
    """The words with the project where the command takes it."""
    arguments = [p for p in command.params if _is(p, 'argument')]
    option = next((p for p in command.params if _is(p, 'option')
                   and '--project' in p.opts), None)
    argument = next((p for p in arguments if p.name in NAMES), None)
    if (argument is None and option is None) or '--help' in words:
        return words
    split = _split(command, words)
    if split is None:
        return words
    places, given = split
    others = [p for p in arguments if p is not argument]
    required = sum(1 for p in others if p.required)

    if option is not None:
        first = words[places[0]] if places else None
        if not given and first is not None and names_folder(first) \
                and len(places) - 1 >= required:
            rest = words[:places[0]] + words[places[0] + 1:]
            return ['--project', first, *rest]
        return words

    if given:
        words, project = _take_option(command, words)
        if project is None:
            return words
        places = _split(command, words)[0]
        return _insert(words, places, arguments.index(argument), project)

    if arguments.index(argument) > 0:
        # Declared last (`mage feature-store skew SERVICE [PROJECT]`) and given first.
        if len(places) == len(arguments) and names_folder(words[places[0]]) \
                and not names_folder(words[places[-1]]):
            project = words[places[0]]
            rest = words[:places[0]] + words[places[0] + 1:]
            return _insert(rest, _split(command, rest)[0], arguments.index(argument), project)
        return words

    variadic = any(p.nargs == -1 for p in others)
    left_out = len(places) <= required or (
        (variadic or len(places) < len(arguments)) and not names_folder(words[places[0]])
        and not os.path.isdir(words[places[0]])
    )
    if left_out and is_project('.') and (places or argument.required):
        return _insert(words, places, 0, '.')
    return words


def _insert(words: List[str], places: List[int], position: int, project: str) -> List[str]:
    at = places[position] if position < len(places) else len(words)
    if position >= len(places) and '--' not in words:
        # Before the options, whose last one could take it for its value.
        at = places[-1] + 1 if places else 0
    return words[:at] + [project] + words[at:]
