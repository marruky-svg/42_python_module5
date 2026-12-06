from abc import ABC, abstractmethod
from typing import Any


class DataProcessor(ABC):
    def __init__(self) -> None:
        super().__init__()
        self.data: list[str] = []
        self._count = 0

    def output(self) -> tuple[int, str]:
        if not self.data:
            return (-1, "No data")
        result = (self._count, self.data.pop(0))
        self._count += 1
        return result

    @abstractmethod
    def ingest(self, data: Any) -> None:
        ...

    @abstractmethod
    def validate(self, data: Any) -> bool:
        ...


class NumericProcessor(DataProcessor):
    def validate(self, data: Any) -> bool:
        def is_number(x: Any) -> bool:
            return isinstance(x, (int, float)) and not isinstance(x, bool)

        if isinstance(data, list):
            return all(is_number(x) for x in data) and len(data) > 0
        return is_number(data)

    def ingest(self, data: int | float | list[int | float]) -> None:
        if not self.validate(data):
            raise TypeError("Improper numeric data")
        if isinstance(data, list):
            self.data += [str(x) for x in data]
        else:
            self.data.append(str(data))


class TextProcessor(DataProcessor):
    def validate(self, data: Any) -> bool:
        if not isinstance(data, (str, list)):
            return False
        if isinstance(data, list):
            if len(data) > 0:
                return all(isinstance(x, str) for x in data)
            else:
                return False
        return True

    def ingest(self, data: str | list[str]) -> None:
        if not self.validate(data):
            raise TypeError("Invalid text data")
        if isinstance(data, list):
            self.data += data
        else:
            self.data.append(data)


class LogProcessor(DataProcessor):
    def validate(self, data: Any) -> bool:
        def is_valid_dict(data: dict[str, str]) -> bool:
            if isinstance(data, dict):
                if all(isinstance(k, str) and
                       isinstance(v, str) for k, v in data.items()):
                    return data.keys() == {"log_level", "log_message"}
                else:
                    return False
            else:
                return False

        if not isinstance(data, (dict, list)):
            return False
        if isinstance(data, list):
            return all(is_valid_dict(x) for x in data) and len(data) > 0
        return is_valid_dict(data)

    def ingest(self, data: dict[str, str] | list[dict[str, str]]) -> None:
        if not self.validate(data):
            raise TypeError("Improper log data")
        if isinstance(data, list):
            self.data += [f"{msg['log_level']}: {msg['log_message']}"
                          for msg in data]
        else:
            data_str = f"{data['log_level']}: {data['log_message']}"
            self.data.append(data_str)


def main() -> None:
    print("=== Code Nexus - Data Processor ===\n")
    print("Testing Numeric Processor...")
    numeric = NumericProcessor()
    print(f"Trying to validate input '42': {numeric.validate(42)}")
    print(f"Trying to validate input 'Hello': {numeric.validate('Hello')}")
    print("Test invalid ingestion of string 'foo' without prior validation:")
    try:
        numeric.ingest("foo")
    except TypeError as ex:
        print(f"Got exception: {ex}")
    try:
        values: list[int | float] = [1, 2, 3, 4, 5]
        numeric.ingest(values)
        print(f"Processing data: {values}")
    except TypeError as ex:
        print(f"Got exception: {ex}")
    print("Extracting 3 values...")
    for _ in range(3):
        i, val = numeric.output()
        print(f"Numeric value {i}: {val}")
    print()
    print("Testing Text Processor...")
    text = TextProcessor()
    print(f"Trying to validate input '42': {text.validate(42)}")
    try:
        texts = ["Hello", "Nexus", "World"]
        text.ingest(texts)
        print(f"Processing data: {texts}")
    except TypeError as ex:
        print(f"Got exception: {ex}")
    print("Extracting 1 value...")
    index, word = text.output()
    print(f"Text value {index}: {word}")
    print()
    print("Testing Log Processor...")
    log = LogProcessor()
    print(f"Trying to validate input 'Hello': {log.validate('Hello')}")
    try:
        logs = [{'log_level': 'NOTICE', 'log_message': 'Connection to server'},
                {'log_level': 'ERROR', 'log_message': 'Unauthorized access!!'}]
        log.ingest(logs)
        print(f"Processing data: {logs}")
    except TypeError as ex:
        print(f"Got exception: {ex}")
    print("Extracting 2 values...")
    for _ in range(2):
        i, msg = log.output()
        print(f"Log entry {i}: {msg}")


if __name__ == "__main__":
    main()
