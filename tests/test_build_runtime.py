import pytest

from tgdl.build_runtime import verify_versions


def verify(python=(3, 14, 10), openssl="OpenSSL 3.5.9 29 Sep 2026", openssl_info=(3, 5, 0, 9, 0),
           sqlite="3.50.4", expat="expat_2.9.0"):
    verify_versions(python, openssl, openssl_info, sqlite, expat)


def test_windows_runtime_baseline_and_later_lts_patch():
    verify()
    verify(openssl="OpenSSL 3.5.10", openssl_info=(3, 5, 0, 10, 0), sqlite="3.54.1", expat="expat_2.10.0")


@pytest.mark.parametrize("kwargs", [
    {"python": (3, 12, 10)},
    {"openssl": "LibreSSL 3.5.9"},
    {"openssl": "OpenSSL 3.0.16", "openssl_info": (3, 0, 0, 16, 0)},
    {"openssl": "OpenSSL 3.5.8", "openssl_info": (3, 5, 0, 8, 0)},
    {"openssl_info": (3, 5, 9)},
    {"openssl_info": (3, 5, 0, 8, 0)},
    {"openssl": "OpenSSL 3.5.9-dev"},
    {"sqlite": "3.49.1"},
    {"expat": "expat_2.7.1"},
    {"expat": "unknown"},
])
def test_rejects_legacy_or_unknown_windows_runtime(kwargs):
    with pytest.raises(ValueError):
        verify(**kwargs)
