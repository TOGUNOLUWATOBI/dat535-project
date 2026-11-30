"""Exercise actual workflow branch guards across push, schedule and manual events."""

import ast
from pathlib import Path
import re
import unittest


ROOT = Path(__file__).resolve().parents[1]
FEATURE = 'refs/heads/ft/further-refactoring-and-cleanup'
DEV = 'refs/heads/dev'
MAIN = 'refs/heads/main'


def job_text(workflow, job):
    text = (ROOT / '.github/workflows' / workflow).read_text()
    match = re.search(rf'^  {job}:\n(.*?)(?=^  [a-zA-Z_]+:|\Z)', text,
                      re.MULTILINE | re.DOTALL)
    if not match:
        raise AssertionError(f'Missing job: {workflow}/{job}')
    return match.group(1)


def expression_value(expression, event, ref):
    """Evaluate only the boolean/string subset used by these GitHub guards."""
    expression = expression.removeprefix('${{').removesuffix('}}').strip()
    for token, value in [('github.event_name', event), ('github.ref', ref),
                         ('github.sha', 'selected-commit')]:
        expression = expression.replace(token, repr(value))
    expression = expression.replace('&&', ' and ').replace('||', ' or ')
    parsed = ast.parse(expression, mode='eval')
    allowed = (ast.Expression, ast.BoolOp, ast.And, ast.Or, ast.Compare,
               ast.Eq, ast.Constant)
    if any(not isinstance(node, allowed) for node in ast.walk(parsed)):
        raise AssertionError(f'Unsupported workflow expression: {expression}')
    return eval(compile(parsed, '<workflow condition>', 'eval'), {'__builtins__': {}})


def enabled(workflow, job, event, ref):
    match = re.search(r'^    if: (.+)$', job_text(workflow, job), re.MULTILINE)
    if not match:
        raise AssertionError(f'Missing branch guard: {workflow}/{job}')
    return bool(expression_value(match.group(1), event, ref))


class WorkflowBranchTests(unittest.TestCase):
    def test_production_all_jobs_reject_non_main_including_manual_dispatch(self):
        for event in ('push', 'workflow_dispatch', 'schedule'):
            for ref in (DEV, FEATURE, 'refs/heads/other', 'refs/tags/v1'):
                for job in ('validate', 'pipeline'):
                    with self.subTest(event=event, ref=ref, job=job):
                        self.assertFalse(enabled('prod.yml', job, event, ref))

    def test_production_main_can_validate_and_process(self):
        for event in ('push', 'workflow_dispatch', 'schedule'):
            for job in ('validate', 'pipeline'):
                with self.subTest(event=event, job=job):
                    self.assertTrue(enabled('prod.yml', job, event, MAIN))

    def test_development_pushes_validate_both_branches_without_processing(self):
        for ref in (DEV, FEATURE):
            with self.subTest(ref=ref):
                self.assertTrue(enabled('dev.yml', 'validate', 'push', ref))
                self.assertFalse(enabled('dev.yml', 'pipeline', 'push', ref))

    def test_development_manual_processing_is_limited_to_its_two_branches(self):
        for ref in (DEV, FEATURE, MAIN, 'refs/heads/other', 'refs/tags/v1'):
            for job in ('validate', 'pipeline'):
                with self.subTest(ref=ref, job=job):
                    self.assertEqual(enabled('dev.yml', job, 'workflow_dispatch', ref),
                                     ref in (DEV, FEATURE))

    def test_development_schedule_runs_from_default_branch_but_checks_out_dev(self):
        for job in ('validate', 'pipeline'):
            self.assertTrue(enabled('dev.yml', job, 'schedule', MAIN))
        checkout = re.search(r'^          ref: (.+)$', job_text('dev.yml', 'validate'),
                             re.MULTILINE).group(1)
        self.assertEqual(expression_value(checkout, 'schedule', MAIN), 'dev')
        for event in ('push', 'workflow_dispatch'):
            for ref in (DEV, FEATURE):
                self.assertEqual(expression_value(checkout, event, ref), 'selected-commit')

    def test_push_filters_and_pull_request_targets_cover_the_intended_branches(self):
        expected = {'dev.yml': {'dev', FEATURE.removeprefix('refs/heads/')},
                    'prod.yml': {'main'},
                    'tests.yml': {'main', 'dev', FEATURE.removeprefix('refs/heads/')}}
        for name, branches in expected.items():
            text = (ROOT / '.github/workflows' / name).read_text()
            actual = re.search(r'^  push:\n(?:[^\n]*\n)*?    branches: \[([^]]+)\]',
                               text, re.MULTILINE).group(1)
            self.assertEqual({x.strip() for x in actual.split(',')}, branches)
        tests = (ROOT / '.github/workflows/tests.yml').read_text()
        self.assertRegex(tests, r'pull_request:\n    branches: \[main, dev\]')


if __name__ == '__main__':
    unittest.main()
