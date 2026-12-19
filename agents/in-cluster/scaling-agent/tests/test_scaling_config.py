from scaling_agent.config import Config


def test_defaults_match_claude_md_step9():
    c = Config()
    s = c.strategy("conservative")
    assert (c.loop_interval_seconds, s.cpu_high, s.cpu_high_window, s.cpu_low, s.cpu_low_window) == (
        60,
        0.75,
        "5m",
        0.25,
        "15m",
    )
    assert (s.scale_up_factor, s.spike_factor, c.flapping_changes, c.flapping_window) == (0.3, 3.0, 4, "10m")
    assert (c.memory_high, c.memory_increase_pct) == (0.85, 15.0)


def test_aggressive_profile():
    s = Config().strategy("aggressive")
    assert (s.name, s.cpu_high, s.scale_up_factor, s.spike_factor, s.cpu_low_window) == (
        "aggressive",
        0.65,
        0.5,
        2.0,
        "30m",
    )


def test_unknown_strategy_is_conservative():
    assert Config().strategy("whatever").name == "conservative"


def test_from_env():
    c = Config.from_env(
        {
            "WATCHED_NAMESPACES": "web-apps, shop ,",
            "LOOP_INTERVAL_SECONDS": "30",
            "CPU_HIGH": "0.8",
            "CPU_LOW_WINDOW": "20m",
            "MEMORY_INCREASE_PCT": "10",
            "PROMETHEUS_URL": "http://p:9090",
            "SPIKE_MIN_RPS": "",
        }
    )
    assert c.watched_namespaces == ("web-apps", "shop")
    assert (c.loop_interval_seconds, c.cpu_high, c.cpu_low_window, c.memory_increase_pct) == (30, 0.8, "20m", 10.0)
    assert (c.prometheus_url, c.spike_min_rps) == ("http://p:9090", 1.0)
    assert Config.from_env({}) == Config()
