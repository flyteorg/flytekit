import os
from typing import TYPE_CHECKING, Iterator, Optional, Tuple

from flyteidl.core.literals_pb2 import LiteralMap

from flytekit import lazy_module
from flytekit.core.data_persistence import FileAccessProvider
from flytekit.loggers import logger
from flytekit.models.literals import Literal, LiteralCollection
from flytekit.models.literals import LiteralMap as ModelLiteralMap

if TYPE_CHECKING:
    from diskcache_community import Cache

joblib = lazy_module("joblib")

# Location on the filesystem where serialized objects will be stored
# TODO: read from config
CACHE_LOCATION = "~/.flyte/local-cache"

_PICKLED_MODEL_MODULES = ("flytekit.models.literals", "flytekit.models.types", "flytekit.models.core.types")


def _recursive_hash_placement(literal: Literal) -> Literal:
    # Base case, hash gets passed through always if set
    if literal.hash is not None:
        return Literal(hash=literal.hash)
    elif literal.collection is not None:
        literals = [_recursive_hash_placement(lit) for lit in literal.collection.literals]
        return Literal(collection=LiteralCollection(literals=literals))
    elif literal.map is not None:
        literal_map = {}
        for key, literal_value in literal.map.literals.items():
            literal_map[key] = _recursive_hash_placement(literal_value)
        return Literal(map=ModelLiteralMap(literal_map))
    else:
        return literal


def _blob_uris(literal: Literal) -> Iterator[str]:
    """Yields the uris of the files, directories and structured datasets referenced by a literal."""
    if literal.collection is not None:
        for lit in literal.collection.literals:
            yield from _blob_uris(lit)
    elif literal.map is not None:
        for lit in literal.map.literals.values():
            yield from _blob_uris(lit)
    elif literal.scalar is not None:
        scalar = literal.scalar
        if scalar.blob is not None:
            yield scalar.blob.uri
        elif scalar.structured_dataset is not None and scalar.structured_dataset.uri:
            yield scalar.structured_dataset.uri
        elif scalar.union is not None:
            yield from _blob_uris(scalar.union.value)


def _missing_local_path(literal_map: ModelLiteralMap) -> Optional[str]:
    """
    Local executions don't upload outputs, so a cached output can point at a local file that a later task moved or
    deleted, or that the OS cleaned out of a temp directory. Returns the first such path, if any.
    """
    for literal in literal_map.literals.values():
        for uri in _blob_uris(literal):
            if FileAccessProvider.is_remote(uri):
                continue
            path = uri[len("file://") :] if uri.startswith("file://") else uri
            if not os.path.exists(path):
                return uri
    return None


def _calculate_cache_key(
    task_name: str,
    cache_version: str,
    input_literal_map: ModelLiteralMap,
    cache_ignore_input_vars: Tuple[str, ...] = (),
) -> str:
    # Traverse the literals and replace the literal with a new literal that only contains the hash
    literal_map_overridden = {}
    for key, literal in input_literal_map.literals.items():
        if key in cache_ignore_input_vars:
            continue
        literal_map_overridden[key] = _recursive_hash_placement(literal)

    # Generate a stable representation of the underlying protobuf by passing `deterministic=True` to the
    # protobuf library.
    hashed_inputs = ModelLiteralMap(literal_map_overridden).to_flyte_idl().SerializeToString(deterministic=True)
    # Use joblib to hash the string representation of the literal into a fixed length string
    return f"{task_name}-{cache_version}-{joblib.hash(hashed_inputs)}"


class LocalTaskCache(object):
    """
    This class implements a persistent store able to cache the result of local task executions.
    """

    _cache: "Cache"
    _initialized: bool = False

    @staticmethod
    def initialize():
        # Import diskcache_community here rather than at module level, so that importing flytekit
        # does not require it unless the local cache is actually used.
        from diskcache_community import Cache, SafeDisk
        from google.protobuf.struct_pb2 import Struct

        disk = SafeDisk.with_types(Struct, modules=_PICKLED_MODEL_MODULES).with_options(on_error="miss")
        LocalTaskCache._cache = Cache(CACHE_LOCATION, disk=disk)
        LocalTaskCache._initialized = True

    @staticmethod
    def clear():
        if not LocalTaskCache._initialized:
            LocalTaskCache.initialize()
        LocalTaskCache._cache.clear()

    @staticmethod
    def get(
        task_name: str, cache_version: str, input_literal_map: ModelLiteralMap, cache_ignore_input_vars: Tuple[str, ...]
    ) -> Optional[ModelLiteralMap]:
        if not LocalTaskCache._initialized:
            LocalTaskCache.initialize()
        serialized_obj = LocalTaskCache._cache.get(
            _calculate_cache_key(task_name, cache_version, input_literal_map, cache_ignore_input_vars)
        )

        if serialized_obj is None:
            return None

        # If the serialized object is a model file, first convert it back to a proto object (which will force it to
        # use the installed flyteidl proto messages) and then convert it to a model object. This will guarantee
        # that the object is in the correct format.
        if isinstance(serialized_obj, ModelLiteralMap):
            literal_map = ModelLiteralMap.from_flyte_idl(ModelLiteralMap.to_flyte_idl(serialized_obj))
        elif isinstance(serialized_obj, bytes):
            # If it is a bytes object, then it is a serialized proto object.
            # We need to convert it to a model object first.o
            pb_literal_map = LiteralMap()
            pb_literal_map.ParseFromString(serialized_obj)
            literal_map = ModelLiteralMap.from_flyte_idl(pb_literal_map)
        else:
            raise ValueError(f"Unexpected object type {type(serialized_obj)}")

        missing = _missing_local_path(literal_map)
        if missing is not None:
            logger.warning(
                f"Ignoring the cached outputs of task {task_name} because the local path {missing} they point to no "
                f"longer exists; the task will run again."
            )
            return None
        return literal_map

    @staticmethod
    def set(
        task_name: str,
        cache_version: str,
        input_literal_map: ModelLiteralMap,
        cache_ignore_input_vars: Tuple[str, ...],
        value: ModelLiteralMap,
    ) -> None:
        if not LocalTaskCache._initialized:
            LocalTaskCache.initialize()
        LocalTaskCache._cache.set(
            _calculate_cache_key(
                task_name,
                cache_version,
                input_literal_map,
                cache_ignore_input_vars,
            ),
            value.to_flyte_idl().SerializeToString(),
        )
