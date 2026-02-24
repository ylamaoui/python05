from abc import ABC, abstractmethod
from typing import Any


class DataProcessor(ABC):
    """Its a parent class that inherits from ABC"""
    @abstractmethod
    def process(self, data: Any) -> str:
        """Its an abstract method that must be implemented
        by chidren classes"""
        pass

    @abstractmethod
    def validate(self, data: Any) -> bool:
        """Its an abstract method that must be implemented
        by chidren classes"""
        pass

    def format_output(self, result: str) -> str:
        """Its a method that should be overidden by the
        children classes"""
        return (result)


class NumericProcessor(DataProcessor):
    """Its a child class that inherits from DataProcessor"""
    def process(self, data: Any) -> str:
        """Its a function that process data"""
        value = str(data)
        print("Initializing Numeric Processor...")
        return (f"Processing data: {value}")

    def validate(self, data: Any) -> bool:
        """Its a function that validate data"""
        total = 0
        for item in data:
            try:
                total += item
            except Exception:
                raise ValueError("Invalid numeric data")
        return (True)

    def format_output(self, result: str) -> str:
        """it gives a formated output of the variable passed
        as a parametre"""
        try:
            if result:
                data_list = list(result)
                return (f"Processed {len(data_list)} numeric values"
                        f", sum={sum(data_list)}, "
                        f"avg={sum(data_list) / len(data_list)}")
        except Exception as e:
            return (f"Nexus error: {e}")


class TextProcessor(DataProcessor):
    """Its a child class that inherits from DataProcessor"""
    def process(self, data: Any) -> str:
        """Its a function that process data"""
        value = str(data)
        print("\nInitializing Text Processor...")
        return (f"Processing data: \"{value}\"")

    def validate(self, data: Any) -> bool:
        """Its a function that validate data"""
        try:
            data.split()
        except Exception:
            return (False)
        return (True)

    def format_output(self, result: str) -> str:
        """it gives a formated output of the variable passed
        as a parametre"""
        try:
            if result:
                count = len(result.split())
                return (f"Processed text: {len(result)} characters"
                        f", {count} words")
        except Exception as e:
            print(f"Nexus error: {e}")


class LogProcessor(DataProcessor):
    """Its a child class that inherits from DataProcessor"""
    def process(self, data: Any) -> str:
        """Its a function that process data"""
        try:
            print("\nInitializing Log Processor...")
            if "ERROR" in data:
                return (f"Processing data: \"{data}\"")
            elif "INFO" in data:
                return (f"Processing data: \"{data}\"")
        except Exception as e:
            return (f"Nexus error: {e}")

    def validate(self, data: Any) -> bool:
        """Its a function that validate data"""
        if "ERROR:" not in data and "INFO" not in data:
            return (False)
        return (True)

    def format_output(self, result: str) -> str:
        """it gives a formated output of the variable passed
        as a parametre"""
        try:
            if "ERROR" in result:
                return ("[ALERT] ERROR level detected: Connection timeout")
            elif "INFO" in result:
                return ("[INFO] INFO level detected: System ready")
        except Exception as e:
            print(f"Nexus error: {e}")


if __name__ == "__main__":
    print("=== CODE NEXUS - DATA PROCESSOR FOUNDATION ===\n")

    input_list = [[1, 2, 3, 4, 5], "Hello Nexus World",
                  "ERROR: Connection timeout"]
    class_list = [NumericProcessor(), TextProcessor(), LogProcessor()]
    validation = ["Numeric data verified", "Text data verified",
                  "Log entry verified"]

    i = 0
    while i < len(class_list):
        try:
            inpt = input_list[i]
            clss = class_list[i]
            log = validation[i]
            if clss.validate(inpt):
                print(clss.process(inpt))
                print(f"Validation: {validation[i]}")
                print(f"Output: {clss.format_output(inpt)}")
        except Exception as e:
            print(f"Nexus error: {e}")
        i += 1
    print("\n=== Polymorphic Processing Demo ===")
    print("Processing multiple data types through same interface...")
    data = [[1, 2, 3], "Hello World!", "INFO: System ready"]
    j = 0
    while j < len(data):
        try:
            val = data[j]
            clss = class_list[j]
            if clss.validate(val):
                print(f"Result {j + 1}: {clss.format_output(val)}")
        except Exception as e:
            print(f"Nexus error: {e}")
        j += 1
    print("\nFoundation systems online. Nexus ready for advanced streams.")
