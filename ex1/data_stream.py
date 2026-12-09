from abc import ABC, abstractmethod
from typing import Any


BATCH = [
    'Hello world',
    [3.14, -1, 2.71],
    [
        {
            'log_level': 'WARNING',
            'log_message': 'Telnet access! Use ssh instead',
        },
        {
            'log_level': 'INFO',
            'log_message': 'User wil is connected',
        },
    ],
    42,
    ['Hi', 'five'],
]


class DataProcessor(ABC):
    def __init__(self) -> None:
        super().__init__()
        self.data: list[str] = []
        self.total = 0
        self._count = 0
        self.name = ""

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

    def stats(self) -> None:
        processed = f"total {self.total} items processed, "
        remaining = f"remaining {len(self.data)} on processor"
        txt = f"{self.name}: " + processed + remaining
        print(txt)


class NumericProcessor(DataProcessor):
    def __init__(self) -> None:
        super().__init__()
        self.name = "Numeric Processor"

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
            self.total += len(data)
        else:
            self.data.append(str(data))
            self.total += 1


class TextProcessor(DataProcessor):
    def __init__(self) -> None:
        super().__init__()
        self.name = "Text Processor"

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
            self.total += len(data)
        else:
            self.data.append(data)
            self.total += 1


class LogProcessor(DataProcessor):
    def __init__(self) -> None:
        super().__init__()
        self.name = "Log Processor"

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
            self.total += len(data)
        else:
            data_str = f"{data['log_level']}: {data['log_message']}"
            self.data.append(data_str)
            self.total += 1


class DataStream:
    def __init__(self) -> None:
        self.processors: list[DataProcessor] = []

    def register_processor(self, proc: DataProcessor) -> None:
        if not isinstance(proc, DataProcessor):
            raise TypeError("Invalid processor type")
        self.processors.append(proc)

    def get_processor(
            self,
            processor_type: type[DataProcessor]
            ) -> DataProcessor:
        for processor in self.processors:
            if type(processor) is processor_type:
                return processor
        raise ValueError(f"No {processor_type.__name__} processor registered")

    def process_stream(self, stream: list[Any]) -> None:
        def error_msg(data: Any) -> None:
            error = "DataStream error - "
            msg = f"Can't process element in stream: {data}"
            txt = error + msg
            print(txt)

        for data in stream:
            for processor in self.processors:
                if processor.validate(data):
                    processor.ingest(data)
                    break
            else:
                error_msg(data)

    def print_processors_stats(self) -> None:
        if self.processors:
            for processor in self.processors:
                processor.stats()
        else:
            print("No processor found, no data")


def main() -> None:
    print("=== Code Nexus - Data Stream ===\n")
    print("Initialize Data Stream...")
    stream_processor = DataStream()
    print("== DataStream statistics ==")
    stream_processor.print_processors_stats()
    print("\nRegistering Numeric Processor")
    stream_processor.register_processor(NumericProcessor())
    print(f"Send first batch of data on stream: {BATCH}")
    stream_processor.process_stream(BATCH)
    print("== DataStream statistics ==")
    stream_processor.print_processors_stats()
    print()
    print("Registering other data processors")
    print("Send the same batch again")
    stream_processor.register_processor(TextProcessor())
    stream_processor.register_processor(LogProcessor())
    stream_processor.process_stream(BATCH)
    print("== DataStream statistics ==")
    stream_processor.print_processors_stats()
    print()
    msg = "Consume some elements from the data " \
        "processors: Numeric 3, Text 2, Log 1"
    print(msg)
    numeric = stream_processor.get_processor(NumericProcessor)
    text = stream_processor.get_processor(TextProcessor)
    log = stream_processor.get_processor(LogProcessor)
    for _ in range(3):
        numeric.output()
    for _ in range(2):
        text.output()
    log.output()
    print("== DataStream statistics ==")
    stream_processor.print_processors_stats()


if __name__ == "__main__":
    main()
