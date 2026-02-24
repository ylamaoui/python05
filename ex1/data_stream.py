from abc import ABC, abstractmethod
from typing import Any, List, Dict, Union, Optional


class DataStream(ABC):
    """Its a parent class that inherits from ABC"""
    def __init__(self, stream_id: str, data_type: str, stream_type: str):
        """It initializes the attributes for different variables"""
        self.stream_id = stream_id
        self.data_type = data_type
        self.stream_type = stream_type
        self.items_processed = 0
        self.batch_processed = 0

    @abstractmethod
    def process_batch(self, data_batch: List[Any]) -> str:
        """Its an abstract method that must be implemented
        by chidren classes"""
        pass

    def filter_data(self, data_batch: List[Any],
                    criteria: Optional[str] = None) -> List[Any]:
        """Its a method that should be overidden by the
        children classes"""
        return (data_batch)

    def get_stats(self) -> Dict[str, Union[str, int, float]]:
        """Its a method that should be overidden by the
        children classes"""
        return {"items": self.items_processed}


class SensorStream(DataStream):
    """Its a child class that inherits from DataStream"""
    def __init__(self, stream_id: str):
        """It initializes the attributes for different variables"""
        super().__init__(stream_id, "Environmental Data", "sensor")

    def process_batch(self, data_batch: List[Any]) -> str:
        """Its a function that process data"""
        t = 0
        count = 0
        for batch in data_batch:
            data = str(batch).split(":")
            if data[0] == "temp":
                t += float(data[1])
                count += 1
        try:
            avg_temp = t / count
        except ZeroDivisionError:
            return ("You cannot divide by zero !!")
        self.batch_processed += 1
        self.items_processed += len(data_batch)
        return (f"{len(data_batch)} readings processed, "
                f"avg temp: {avg_temp}°C")

    def filter_data(self, data_batch: List[Any],
                    criteria: Optional[str] = None) -> List[Any]:
        """Its a function that filter data"""
        if criteria is None:
            return (data_batch)
        elif criteria == "high-priority":
            temp_lst = []
            for batch in data_batch:
                arg_list = str(batch).split(":")
                if arg_list[0] == "temp":
                    temp_lst.append(batch)
            return (temp_lst)
        else:
            raise ValueError("Invalid criteria")

    def get_stats(self) -> Dict[str, Union[str, int, float]]:
        """It gathers stats and returns them as a dict"""
        return {"- Sensor data": f"{self.items_processed} readings processed"}


class TransactionStream(DataStream):
    """Its a child class that inherits from DataStream"""
    def __init__(self, stream_id: str):
        """It initializes the attributes for different variables"""
        super().__init__(stream_id, "Financial Data", "transaction")

    def process_batch(self, data_batch: List[Any]) -> str:
        """Its a function that process data"""
        buy = 0
        sell = 0
        for batch in data_batch:
            data = str(batch).split(":")
            if data[0] == "buy":
                buy += int(data[1])
            elif data[0] == "sell":
                sell += int(data[1])
        net_flow = buy - sell
        if net_flow >= 0:
            result = f"+{net_flow}"
        else:
            result = net_flow
        self.batch_processed += 1
        self.items_processed += len(data_batch)
        return (f"{len(data_batch)} operations, net flow: {result} units")

    def filter_data(self, data_batch: List[Any],
                    criteria: Optional[str] = None) -> List[Any]:
        """Its a function that filter data"""
        if criteria is None:
            return (data_batch)
        elif criteria == "high-priority":
            buy_lst = []
            for batch in data_batch:
                arg_list = str(batch).split(":")
                if arg_list[0] == "buy" and int(arg_list[1]) >= 100:
                    buy_lst.append(batch)
            return (buy_lst)
        elif criteria == "sell":
            sell_lst = []
            for batch in data_batch:
                arg_list = str(batch).split(":")
                if arg_list[0] == "sell":
                    sell_lst.append(batch)
            return (sell_lst)
        else:
            raise ValueError("Invalid criteria")

    def get_stats(self) -> Dict[str, Union[str, int, float]]:
        """It gathers stats and returns them as a dict"""
        return {"- Transaction data":
                f"{self.items_processed} operations processed"}


class EventStream(DataStream):
    """Its a child class that inherits from DataStream"""
    def __init__(self, stream_id: str):
        """It initializes the attributes for different variables"""
        super().__init__(stream_id, "System Events", "event")

    def process_batch(self, data_batch: List[Any]) -> str:
        """Its a function that process data"""
        count = 0
        for batch in data_batch:
            if batch == "error":
                count += 1
        self.batch_processed += 1
        self.items_processed += len(data_batch)
        return (f"{len(data_batch)} events, {count} error detected")

    def filter_data(self, data_batch: List[Any],
                    criteria: Optional[str] = None) -> List[Any]:
        """Its a function that filter data"""
        if criteria is None:
            return (data_batch)
        elif criteria == "error":
            error_lst = []
            for batch in data_batch:
                if batch == "error":
                    error_lst.append(batch)
            return (error_lst)
        else:
            raise ValueError("Invalid criteria")

    def get_stats(self) -> Dict[str, Union[str, int, float]]:
        """It gathers stats and returns them as a dict"""
        return {"- Event data": f"{self.items_processed} events processed"}


class StreamProcessor():
    """Its the manager class that manages all the stream classes"""
    def __init__(self) -> None:
        """It initializes the attributes for different variables"""
        self.stream_lst = []
        self.batch_lst = []

    def add_stream(self, stream: DataStream) -> None:
        """It adds a stream to the stream list"""
        self.stream_lst.append(stream)

    def add_batch(self, batch: list) -> None:
        """it adds a batch to the batch list"""
        self.batch_lst.append(batch)

    def init_stream(self) -> None:
        """it initializes all the streams of the stream list"""
        i = 0
        while i < len(streams_lst):
            try:
                batch = self.batch_lst[i]
                stream = self.stream_lst[i]
                print(f"Initializing {stream.stream_type.capitalize()} "
                      "Stream...")
                print(f"Stream ID: {stream.stream_id}, Type: "
                      f"{stream.data_type}")
                filter = stream.filter_data(batch)
                print(f"Processing {stream.stream_type} batch: "
                      f"{str(filter).replace("'", "")}")
                print(f"{stream.stream_type.capitalize()} analysis: "
                      f"{stream.process_batch(filter)}\n")
            except Exception as e:
                print(f"Error!, system return {e}")
            i += 1

    def stream_process(self) -> None:
        """Its a function that process a stream"""
        i = 0
        while i < len(streams_lst):
            try:
                batch = self.batch_lst[i]
                stream = self.stream_lst[i]
                filtr = stream.filter_data(batch)
                stream.process_batch(filtr)
                stats = stream.get_stats()
                for key, value in stats.items():
                    print(f"{key}: {value}")
            except Exception as e:
                print(f"Error!, system return {e}")
            i += 1

    def process_filtered_batches(self) -> None:
        """Its a function that process filtered data"""
        sensor = 0
        trans = 0
        s = self.stream_lst
        s_data = s[0].filter_data(self.batch_lst[0], "high-priority")
        sensor = len(s_data)
        t_data = s[1].filter_data(self.batch_lst[1], "high-priority")
        trans = len(t_data)
        print(f"Filtered results: {sensor} critical sensor alerts, "
              f"{trans} large transaction")


if __name__ == "__main__":
    streams_lst = [SensorStream("SENSOR_001"),
                   TransactionStream("TRANS_001"),
                   EventStream("EVENT_001")]
    batch_lst = [
            ["temp:22.5", "humidity:65", "pressure:1013"],
            ["buy:100", "sell:150", "buy:75"],
            ["login", "error", "logout"]]
    new_batch = [
            ["temp:14.5", "temp:33.2"],
            ["buy:100", "sell:150", "buy:75", "sell:250"],
            ["login", "error", "logout"]]
    new_stream = [SensorStream("SENSOR_001"),
                  TransactionStream("TRANS_001"),
                  EventStream("EVENT_001")]
    print("=== CODE NEXUS - POLYMORPHIC STREAM SYSTEM ===\n")
    s1 = StreamProcessor()
    for stream in streams_lst:
        s1.add_stream(stream)
    for batch in batch_lst:
        s1.add_batch(batch)
    s1.init_stream()
    print("=== Polymorphic Stream Processing ===")
    print("Processing mixed stream types through unified interface...\n")
    s2 = StreamProcessor()
    for stream in new_stream:
        s2.add_stream(stream)
    for batch in new_batch:
        s2.add_batch(batch)
    print("Batch 1 Results:")
    s2.stream_process()
    print("\nStream filtering active: High-priority data only")
    s2.process_filtered_batches()
    print("\nAll streams processed successfully. Nexus throughput optimal.")
