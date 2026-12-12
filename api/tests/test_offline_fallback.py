from services.fallback import choose_fallback


def test_choose_fallback_returns_first_option():
    route = {"fallbacks": [{"selected_model": "local-llm", "provider": "local"}]}
    out = choose_fallback(route)
    assert out and out["selected_model"] == "local-llm"


def test_attempt_plan_preserves_configured_local_fallback_before_policy():
    from services.fallback import resolve_provider_attempt_plan
    from services.orchestrate import _model_provider

    registry = {
        "primary": {"provider": "local", "max_context_tokens": 32000},
        "cloud": {"provider": "cloud", "max_context_tokens": 128000},
        "configured": {"provider": "local", "max_context_tokens": 24000},
    }

    def unexpected_policy(*args, **kwargs):
        raise AssertionError("configured selection must precede profile preferences")

    plan = resolve_provider_attempt_plan(
        registry=registry,
        route={"fallbacks": [
            {"selected_model": "cloud", "provider": "cloud"},
            {"selected_model": "configured", "provider": "cloud"},
        ]},
        selected_model="primary", selected_provider="local", local_only=True,
        cost_mode="low", latency_mode="fast", policy_pick_model=unexpected_policy,
        model_provider=_model_provider,
    )
    assert [(a.model, a.provider, a.max_context_tokens, a.role) for a in plan] == [
        ("primary", "local", 32000, "primary"),
        ("configured", "local", 24000, "fallback"),
    ]


def test_attempt_plan_retains_local_only_substitution_and_fail_closed():
    from services.fallback import resolve_provider_attempt_plan
    from services.orchestrate import _model_provider, _policy_pick_model

    for available in (True, False):
        registry = ({"local": {"provider": "local", "max_context_tokens": 16000}}
                    if available else {})
        plan = resolve_provider_attempt_plan(
            registry=registry,
            route={"fallbacks": [{"selected_model": "cloud", "provider": "cloud"}]},
            selected_model="primary", selected_provider="local", local_only=True,
            cost_mode="low", latency_mode="fast", policy_pick_model=_policy_pick_model,
            model_provider=_model_provider,
        )
        assert [a.model for a in plan] == (["primary", "local"] if available else ["primary"])
        assert all(a.provider == "local" for a in plan)
