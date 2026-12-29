from flytekit.utils.dict_formatter import format_dict


def test_format_dict_plain_placeholder():
    # Documented in format_dict's docstring: a plain "{key}" placeholder is
    # replaced from update_dict, preserving the value's type when it is the
    # whole string.
    result = format_dict(
        "sagemaker",
        {"EndpointConfigName": "{endpoint_config_name}", "Count": "{count}"},
        {"endpoint_config_name": "my-endpoint-config", "count": 3},
    )
    assert result == {"EndpointConfigName": "my-endpoint-config", "Count": 3}


def test_format_dict_plain_placeholder_embedded():
    result = format_dict("test", {"url": "https://example.com/{id}"}, {"id": 42})
    assert result == {"url": "https://example.com/42"}


def test_format_dict_unknown_placeholder_left_untouched():
    result = format_dict("test", {"url": "https://example.com/{id}"}, {"other": 1})
    assert result == {"url": "https://example.com/{id}"}


def test_format_dict_nested_placeholder_still_works():
    result = format_dict("test", {"a": "{inputs.a}"}, {"inputs": {"a": 1}})
    assert result == {"a": 1}
