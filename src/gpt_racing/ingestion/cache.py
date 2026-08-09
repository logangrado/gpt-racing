#!/usr/bin/env python3

import hashlib
import inspect
import json
from typing import Callable

from gpt_racing import logger


def _collect_func_signature_and_args(func: callable, args: tuple, kwargs: dict) -> dict:
    """
    Inspects the given function `func`, and determines all positional and keyword arguments that the function has.
    It then combines these with the provided `args` and `kwargs`.

    Parameters:
    - func (callable): The function to inspect.
    - args (tuple): The positional arguments provided to the function.
    - kwargs (dict): The keyword arguments provided to the function.

    Returns:
    - dict: A dictionary containing all arguments and their values.
    """
    # Get the signature of the function
    sig = inspect.signature(func)

    # Initialize a dictionary to hold the arguments and their default values
    args_dict = {**kwargs}

    # Iterate over the parameters of the function
    for i, (name, param) in enumerate(sig.parameters.items()):
        # Check if we have a provided positional arg
        if len(args) > i:
            if name in args_dict:
                raise ValueError(f"Multiple values provided for arg {name}")
            args_dict[name] = args[i]

        else:
            if name not in args_dict:
                args_dict[name] = param.default

    return args_dict


class CachingProxy:
    """Generic disk-caching proxy for a raw client's methods.

    Wraps arbitrary method calls, hashes `(method_name, args)` to a JSON file under
    `cache_path`, and serves cached results on a hit. The wrapped client is only
    constructed (via `client_factory`) lazily, on the first cache miss — so a fully
    cached run never needs to authenticate. Backend-agnostic: any ingestion backend
    can reuse this by supplying its own `client_factory`.
    """

    def __init__(self, client_factory: Callable[[], object], cache_path, no_cache: frozenset = frozenset()):
        self._client_factory = client_factory
        self._client = None
        self._cache_path = cache_path
        self._no_cache = no_cache

    def _get_client(self):
        if self._client is None:
            self._client = self._client_factory()
        return self._client

    def _cache_wrapper(self, func, func_name):
        def wrapper(*args, **kwargs):
            # Collect all args
            all_kwargs = _collect_func_signature_and_args(func, args, kwargs)

            # Determine cache path
            hash_str = hashlib.sha256((func_name + json.dumps(all_kwargs, sort_keys=True)).encode()).hexdigest()
            cache_path = self._cache_path / "ir_data_client" / hash_str[:2] / hash_str[2:]
            data_path = cache_path / "data.json"

            # Check for cache.
            if data_path.is_file():
                logger.info("Reading cache")
                with open(data_path, "r") as f:
                    result = json.load(f)
            else:
                # Cache miss — authenticate and fetch
                logger.info("Retrieving result")
                result = func(*args, **kwargs)
                data_path.parent.mkdir(exist_ok=True, parents=True)
                logger.info("Writing cache")
                with open(data_path, "w") as f:
                    json.dump(result, f)

            return result

        return wrapper

    def __getattr__(self, attr):
        if attr in self.__dict__:
            return getattr(self, attr)

        if attr in self._no_cache:
            return getattr(self._get_client(), attr)

        return self._cache_wrapper(getattr(self._get_client(), attr), attr)
