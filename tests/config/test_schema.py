#!/usr/bin/env python3

import pytest

from gpt_racing.config import Penalty


class TestPenaltyValidation:
    def test_user_id_only_valid(self):
        p = Penalty(user_id=1, time=5)
        assert p.user_id == 1

    def test_name_only_valid(self):
        p = Penalty(name="Alice", time=5)
        assert p.name == "Alice"

    def test_both_raises(self):
        from pydantic import ValidationError

        with pytest.raises(ValidationError):
            Penalty(user_id=1, name="Alice", time=5)

    def test_neither_raises(self):
        from pydantic import ValidationError

        with pytest.raises(ValidationError):
            Penalty(time=5)
