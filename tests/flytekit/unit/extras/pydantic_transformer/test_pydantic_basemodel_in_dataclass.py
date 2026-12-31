import enum
import typing
from dataclasses import dataclass, field

from pydantic import BaseModel, ConfigDict, computed_field

from flytekit import task, workflow
from flytekit.core.context_manager import FlyteContextManager
from flytekit.core.type_engine import TypeEngine
from flytekit.interaction.click_types import JsonParamType
from flytekit.types.file import FlyteFile


def test_pydantic_basemodel_in_dataclass():
    from dataclasses import dataclass, field

    # Define InnerBM using Pydantic BaseModel
    class InnerBM(BaseModel):
        a: int = -1
        b: float = 3.14
        c: str = "Hello, Flyte"
        d: bool = False

    # Define the dataclass DC
    @dataclass
    class DC:
        a: int = -1
        b: float = 3.14
        c: str = "Hello, Flyte"
        d: bool = False
        inner_bm: InnerBM = field(default_factory=lambda: InnerBM())

    # Task to check DC instance
    @task
    def t_dc(dc: DC):
        assert isinstance(dc, DC)
        assert isinstance(dc.inner_bm, InnerBM)

    # Task to check InnerBM instance
    @task
    def t_inner(inner_bm: InnerBM):
        assert isinstance(inner_bm, InnerBM)

    # Task to check primitive attributes
    @task
    def t_test_primitive_attributes(a: int, b: float, c: str, d: bool):
        assert isinstance(a, int), f"a is not int, it's {type(a)}"
        assert a == -1
        assert isinstance(b, float), f"b is not float, it's {type(b)}"
        assert b == 3.14
        assert isinstance(c, str), f"c is not str, it's {type(c)}"
        assert c == "Hello, Flyte"
        assert isinstance(d, bool), f"d is not bool, it's {type(d)}"
        assert d is False
        print("All primitive attributes passed strict type checks.")

    # Define the workflow
    @workflow
    def wf(dc: DC):
        t_dc(dc=dc)
        t_inner(inner_bm=dc.inner_bm)
        t_test_primitive_attributes(a=dc.a, b=dc.b, c=dc.c, d=dc.d)
        t_test_primitive_attributes(
            a=dc.inner_bm.a, b=dc.inner_bm.b, c=dc.inner_bm.c, d=dc.inner_bm.d
        )

    # Create an instance of DC and run the workflow
    dc_instance = DC()
    wf(dc=dc_instance)


def test_pydantic_basemodel_in_pydantic_dataclass():
    from pydantic import Field
    from pydantic.dataclasses import dataclass

    # Define InnerBM using Pydantic BaseModel
    class InnerBM(BaseModel):
        a: int = -1
        b: float = 3.14
        c: str = "Hello, Flyte"
        d: bool = False

    # Define the Pydantic dataclass DC
    @dataclass
    class DC:
        a: int = -1
        b: float = 3.14
        c: str = "Hello, Flyte"
        d: bool = False
        inner_bm: InnerBM = Field(default_factory=lambda: InnerBM())

    # Task to check DC instance
    @task
    def t_dc(dc: DC):
        assert isinstance(dc, DC)
        assert isinstance(dc.inner_bm, InnerBM)

    # Task to check InnerBM instance
    @task
    def t_inner(inner_bm: InnerBM):
        assert isinstance(inner_bm, InnerBM)

    # Task to check primitive attributes
    @task
    def t_test_primitive_attributes(a: int, b: float, c: str, d: bool):
        assert isinstance(a, int), f"a is not int, it's {type(a)}"
        assert a == -1
        assert isinstance(b, float), f"b is not float, it's {type(b)}"
        assert b == 3.14
        assert isinstance(c, str), f"c is not str, it's {type(c)}"
        assert c == "Hello, Flyte"
        assert isinstance(d, bool), f"d is not bool, it's {type(d)}"
        assert d is False
        print("All primitive attributes passed strict type checks.")

    # Define the workflow
    @workflow
    def wf(dc: DC):
        t_dc(dc=dc)
        t_inner(inner_bm=dc.inner_bm)
        t_test_primitive_attributes(a=dc.a, b=dc.b, c=dc.c, d=dc.d)
        t_test_primitive_attributes(
            a=dc.inner_bm.a, b=dc.inner_bm.b, c=dc.inner_bm.c, d=dc.inner_bm.d
        )

    # Create an instance of DC and run the workflow
    dc_instance = DC()
    wf(dc=dc_instance)


class Color(enum.Enum):
    RED = "red"
    BLUE = "blue"


class Model(BaseModel):
    model_config = ConfigDict(extra="forbid")

    a: int = -1
    color: Color = Color.RED

    @computed_field
    @property
    def double(self) -> int:
        return self.a * 2


class OtherModel(BaseModel):
    name: str


@dataclass
class Inner:
    model: Model


@dataclass
class Outer:
    inner: Inner
    models: typing.List[Model] = field(default_factory=list)
    by_id: typing.Dict[int, Model] = field(default_factory=dict)
    optional: typing.Optional[Model] = None
    union: typing.Union[OtherModel, Model, None] = None


def _round_trip(value, python_type):
    ctx = FlyteContextManager.current_context()
    lt = TypeEngine.to_literal_type(python_type)
    lv = TypeEngine.to_literal(ctx, value, python_type, lt)
    return TypeEngine.to_python_value(ctx, lv, python_type)


def test_basemodel_nested_in_dataclass_fields():
    value = Outer(
        inner=Inner(Model(a=1, color=Color.BLUE)),
        models=[Model(a=2)],
        by_id={3: Model(a=3)},
        optional=Model(a=4),
        union=Model(a=5),
    )
    assert _round_trip(value, Outer) == value
    assert _round_trip({1: value.inner}, typing.Dict[int, Inner]) == {1: value.inner}

    only_defaults = Outer(inner=Inner(Model()))
    assert _round_trip(only_defaults, Outer) == only_defaults


def test_dataclass_with_basemodel_has_schema():
    lt = TypeEngine.to_literal_type(Outer)
    # mashumaro alone can't describe a dataclass that has a default for a field with a model in it.
    assert lt.metadata["title"] == "Outer"
    assert set(lt.metadata["properties"]) == {"inner", "models", "by_id", "optional", "union"}
    assert lt.structure.dataclass_type["optional"].union_type is not None

    guessed = TypeEngine.guess_python_type(lt)
    assert [f for f in guessed.__annotations__] == ["inner", "models", "by_id", "optional", "union"]


def test_attribute_access_to_basemodels_in_dataclass():
    @task
    def total(models: typing.List[Model]) -> int:
        return sum(m.a for m in models)

    @task
    def value(model: Model) -> int:
        return model.a

    @workflow
    def wf(o: Outer) -> typing.Tuple[int, int, int]:
        return total(models=o.models), value(model=o.models[1]), value(model=o.inner.model)

    assert wf(o=Outer(inner=Inner(Model(a=7)), models=[Model(a=1), Model(a=2)])) == (3, 2, 7)


def test_flytefile_in_basemodel_in_dataclass(tmp_path):
    class FileModel(BaseModel):
        file: FlyteFile

    @dataclass
    class DC:
        model: FileModel

    path = tmp_path / "in.txt"
    path.write_text("hello")

    result = _round_trip(DC(FileModel(file=FlyteFile(str(path)))), DC)
    with open(result.model.file) as f:
        assert f.read() == "hello"


def test_cli_input_for_basemodel_in_dataclass():
    value = JsonParamType(Outer).convert('{"inner": {"model": {"a": 1}}, "models": [{"a": 2}]}', None, None)
    assert value == Outer(inner=Inner(Model(a=1)), models=[Model(a=2)])
