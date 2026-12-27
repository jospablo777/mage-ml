import copy
import random
import textwrap
import unittest
from datetime import datetime

import yaml

from mage_ai.shared.yaml_edit import rewrite

TEXT = textwrap.dedent('''\
    # What starts this pipeline.
    triggers:
    # Every night, after the sales arrive.
    - name: nightly   # shown in the list
      description: Calculates the
        features.
      schedule_type: time
      schedule_interval: '0 6 * * *'
      status: inactive   # switched on in production
      settings:
        # Seconds.
        timeout: 600

    # By hand.
    - name: by_hand
      schedule_type: api
      status: active
    # The end.
''')


class RewriteTest(unittest.TestCase):
    def change(self, text, change):
        data = yaml.safe_load(text)
        change(data)
        result = rewrite(text, data)
        self.assertEqual(yaml.safe_load(result), data)
        return result

    def lines(self, before, after):
        """The lines that left the text, and the ones that came."""
        old, new = before.splitlines(), after.splitlines()
        return [x for x in old if x not in new], [x for x in new if x not in old]

    def test_one_word_changes_one_line(self):
        result = self.change(TEXT, lambda d: d['triggers'][0].update(status='active'))
        self.assertEqual(self.lines(TEXT, result), (
            ['  status: inactive   # switched on in production'],
            ['  status: active   # switched on in production']))
        self.assertEqual(rewrite(TEXT, yaml.safe_load(TEXT)), TEXT)

    def test_a_nested_key_changes_comes_and_goes_in_its_place(self):
        result = self.change(TEXT, lambda d: d['triggers'][0]['settings'].update(
            timeout=900, timeout_status='failed'))
        self.assertEqual(self.lines(TEXT, result), (
            ['    timeout: 600'], ['    timeout: 900', '    timeout_status: failed']))
        self.assertEqual(self.change(result, lambda d: d['triggers'][0]['settings'].update(
            timeout=600) or d['triggers'][0]['settings'].pop('timeout_status')), TEXT)

    def test_an_entry_comes_and_goes_without_touching_the_others(self):
        entry = dict(name='weekly', status='active', variables=dict(answer='yes', days=[1, 2]))
        result = self.change(TEXT, lambda d: d['triggers'].append(entry))
        self.assertTrue(result.startswith(TEXT.split('# The end.')[0]))
        self.assertEqual(self.change(result, lambda d: d['triggers'].pop()), TEXT)
        # An entry leaves with its own comment.
        result = self.change(TEXT, lambda d: d['triggers'].pop(1))
        self.assertNotIn('# By hand.', result)
        self.assertIn('# Every night', result)

    def test_text_that_yaml_reads_as_something_else_is_quoted(self):
        for value in ('yes', '12:30', '0600', 'null', '', ' padded ', 'a: b # c', 'two\nlines'):
            with self.subTest(value=value):
                self.change(TEXT, lambda d, value=value: d['triggers'][0].update(description=value))

    def test_a_list_of_nothing_a_flow_style_and_an_anchor_still_load_as_asked(self):
        self.assertEqual(self.change('triggers: []  # none yet\n',
                                     lambda d: d['triggers'].append(dict(name='a'))),
                         'triggers:\n  - name: a  # none yet\n')
        self.change('triggers:\n', lambda d: d.update(triggers=[dict(name='a')]))
        self.change('triggers: [{name: a, status: active}]\n',
                    lambda d: d['triggers'][0].update(status='inactive'))
        self.change('base: &b {x: 1}\ntriggers:\n- <<: *b\n  name: a\n',
                    lambda d: d['triggers'][0].update(name='b'))
        self.assertEqual(rewrite('', dict(triggers=[])), 'triggers: []\n')
        self.change(TEXT.rstrip('\n'), lambda d: d.update(more=1))

    def test_any_change_loads_as_asked(self):
        """Random changes of random places, with values of every type."""
        chance = random.Random(38)
        values = [None, True, 0, 1.5, 'text', 'no', '#x', '- a', [], {}, [1, 'b'], dict(a=1),
                  dict(a=dict(b=[dict(c='d')])), datetime(2026, 1, 1, 6), 'ñandú', 'a\n\nb\n']

        def places(data):
            found = [data]
            for value in (data.values() if isinstance(data, dict) else data):
                if isinstance(value, (dict, list)):
                    found += places(value)
            return found

        for round_ in range(400):
            text = TEXT
            for _ in range(4):
                data = yaml.safe_load(text)
                place = chance.choice(places(data))
                value = copy.deepcopy(chance.choice(values))
                if isinstance(place, dict):
                    key = chance.choice([*place, 'new', 'on'])
                    if chance.random() < 0.3:
                        place.pop(key, None)
                    else:
                        place[key] = value
                elif place and chance.random() < 0.5:
                    index = chance.randrange(len(place))
                    if chance.random() < 0.5:
                        place.pop(index)
                    else:
                        place[index] = value
                else:
                    place.append(value)
                result = rewrite(text, data)
                self.assertEqual(yaml.safe_load(result), data, f'round {round_}:\n{text}')
                text = result
                if not data:
                    break
