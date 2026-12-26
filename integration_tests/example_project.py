"""The project `mage init` makes, run without the internet."""
from pathlib import Path

URL = 'https://raw.githubusercontent.com/datasciencedojo/datasets/master/titanic.csv?raw=True'
ROWS = """PassengerId,Survived,Pclass,Name,Sex,Age,SibSp,Parch,Ticket,Fare,Cabin,Embarked
1,0,3,"Reed, Ann",female,22,1,0,A1,7.25,,S
2,1,1,"Hale, Tom",male,38,1,0,B2,71.28,C85,C
3,1,3,"Cole, Eve",female,,0,2,C3,7.92,,Q
"""


def local_example(project: Path) -> None:
    """example_pipeline reads a small file here instead of GitHub, which answered 503 once
    and failed four database tests with it."""
    data = project / 'titanic.csv'
    data.write_text(ROWS)
    loader = project / 'data_loaders' / 'load_titanic.py'
    code = loader.read_text()
    assert code.count(f"'{URL}'") == 1, 'load_titanic.py reads another address'
    loader.write_text(code.replace(f"'{URL}'", repr(str(data))))
