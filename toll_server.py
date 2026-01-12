import asyncio
import json
from datetime import datetime

# =========================================================
#   TOLL CALCULATOR
# =========================================================

class TollCalculator:
    """
    Purpose:
        Computes the exit toll fees based on the vehicle’s distance traveled.
    """
    def calculateFee(self, entry_km, exit_km) -> float:
        try:
            distance = abs(exit_km - entry_km)
            return distance * 2
        except:
            return 0.0


# =========================================================
#   STATISTICS MODULE
# =========================================================

class StatisticsModule:
    """
    Purpose:
        Track and update real-time statistics for the highway system.
    """
    def __init__(self):
        self.total_vehicles_served = 0
        self.total_fees_collected = 0.0

    def updateCount(self, vehicleStatus: str, fee: float):
        # If a vehicle is entering, increment total vehicles served.
        if vehicleStatus.lower() == "entry":
            self.total_vehicles_served += 1
        # Every entry and exit will yield a fee
        self.total_fees_collected += fee

    def getCollectedFees(self) -> float:
        return self.total_fees_collected


# =========================================================
#   VEHICLE TRACKER
# =========================================================

class VehicleTracker:
    """
    Purpose:
        Maintains real-time in-memory records of vehicles currently on the highway.
    """
    def __init__(self, statistics: StatisticsModule):
        # List of vehicles
        self.active_vehicles = []
        self.statistics = statistics

    async def processInformation(self, process_queue: asyncio.Queue):
        while True:
            plate, status, fee = await process_queue.get()
            
            try:
                if status.lower() == "entry":
                    self.active_vehicles.append(plate)
                else:
                    self.active_vehicles.remove(plate)

                self.statistics.updateCount(status, float(fee))
                
            except Exception as e:
                print(f"Error about PLATE {plate}: {e}")    

            finally:
                process_queue.task_done()  # Mark task as done

    def getActiveVehicleCount(self) -> int:
        return len(self.active_vehicles)


# =========================================================
#   MESSAGE PARSER
# =========================================================

class MessageParser:
    """
    Purpose:
        Parses and validates the incoming messages before further processing.

    Message Format (expected JSON):
        {
          "messageType": "Entry" or "Exit",
          "plateNumber": "<string>",
          "timeStamp": "<string>",
          "accessPoint": "<int>",
          "kilometerMark": <int>,
          "tollBooth": "<int>",
          "tollFare": "<int>"
        }
    """
    def parseMessage(self, rawData: str) -> dict:
        try:
            data = json.loads(rawData)
            return data
        except json.JSONDecodeError:
            return None

    def validateMessage(self, transactionObject: dict) -> bool:
        required_fields = ["messageType", "plateNumber", "timeStamp", "accessPoint", "kilometerMark", "tollBooth", "tollFare"]
        if not transactionObject:
            return False
        for field in required_fields:
            if field not in transactionObject:
                return False
        return True


# =========================================================
#   DISPLAY / CONSOLE
# =========================================================

class DisplayConsole:
    """
    Purpose:
        Presents real-time statistics (vehicles on highway, total served, fees collected)
        in the console after each transaction.
    """
    def __init__(self, vehicleTracker: VehicleTracker, stats: StatisticsModule):
        self.vehicleTracker = vehicleTracker
        self.stats = stats

    async def showRealTimeStats(self):
        while True:
            time = datetime.now().strftime("%H:%M:%S")
            active_vehicles = self.vehicleTracker.getActiveVehicleCount()
            total_served = self.stats.total_vehicles_served
            total_fees = self.stats.total_fees_collected

            print(f"===== ===== ===== [{time}] ===== ===== =====")
            print(f" Active Vehicles on Highway : {active_vehicles}")
            print(f" Total Vehicles Processed   : {total_served}")
            print(f" Total Fees Collected       : {total_fees:.2f}")
            print("===== ===== ===== ========== ===== ===== =====\n\n")
            await asyncio.sleep(5) 


# =========================================================
#   MESSAGE HANDLER
# =========================================================

class MessageHandler:
    """
    Purpose:
        Coordinates the logic of handling a message once it’s parsed and validated.
        Generates the structure of the receipt based on information available
    """
    def __init__(self, toll_calculator: TollCalculator):
        self.vehicles = {} #PlateNumber: EntryKM
        self.toll_calculator = toll_calculator

    async def handlePoints(self, point: int, queues: dict, process_queue: asyncio.Queue):
        while True:
            client_info, writer = await queues[point].get()
            
            try:
                receipt = ""
                msg_type = client_info['messageType']
                plate_no = client_info['plateNumber']
                fee = client_info['tollFare']
                km_mark = client_info['kilometerMark']
                num = client_info['device']

                if msg_type.lower() == "entry":
                    self.vehicles[plate_no] = km_mark
                else:
                    entry_km = self.vehicles[plate_no]
                    fee = self.toll_calculator.calculateFee(entry_km, km_mark)
                    del self.vehicles[plate_no]

                receipt = self.generateReceipt(msg_type, plate_no, client_info, fee, num) 

                await process_queue.put((plate_no, msg_type, fee)) # Have processInformation() add or remove vehicle
                #                                                    processInformation == recordEntry and recordExit
                
                writer.write(receipt.encode()) # Respond to client with receipt
                await writer.drain()
                
            except Exception as e:
                print(f"Error in POINT {point}: {e}")    

            finally:
                writer.close()
                await writer.wait_closed()     
                queues[point].task_done()  # Mark task as done    

    def generateReceipt(self, msg_type: str, plate_no: str, data: dict, fee: float, num: int) -> str:
        time_now = data.get("timeStamp", "Unknown")
        access_point = data.get("accessPoint", "Unknown")
        booth_id = data.get("tollBooth", "Unknown")
        km_mark = data.get("kilometerMark", 0)

        receipt = (
            "========== RoadRanger Highway Receipt ==========\n"
            f"Transaction Time  : {time_now}\n"
            f"Transaction Type  : {msg_type}\n"
            f"Plate Number      : {plate_no}\n\n"

            f"Access Point      : {access_point}\n"
            f"Toll Booth ID     : {booth_id}\n"
            f"Kilometer Mark    : {km_mark}\n"
            "-------------------------------------------------\n"
            f"Charges           : {fee:.2f}\n"
            f"================================== DEVICE # {num} ===\n\n"
        )
        return receipt


# =========================================================
#   CONNECTION MANAGER (SERVER)
# =========================================================

class ConnectionManager:
    """
    Purpose:
        Listens for incoming client connections and spawns tasks to handle them concurrently.
    """
    def __init__(self, host: str, port: int, parser: MessageParser,
                 handler: MessageHandler, vehicleTracker: VehicleTracker,
                 display: DisplayConsole):
        self.host = host
        self.port = port
        self.parser = parser
        self.handler = handler
        self.vehicleTracker = vehicleTracker
        self.display = display

        self.queues = {}
        self.is_display = False
        self.process_queue = asyncio.Queue()

    async def startServer(self):
        for point in range(1, 19):
            self.queues[point] = asyncio.Queue() # Creates queues for each access point
            asyncio.create_task(self.handler.handlePoints(point, self.queues, self.process_queue)) 

        asyncio.create_task(self.vehicleTracker.processInformation(self.process_queue))

        server = await asyncio.start_server(self.handleClient, self.host, self.port)
        print(f"Server started on {self.host}:{self.port}\n")
        async with server:
            await server.serve_forever()

    async def handleClient(self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter):
        try:
            data = await reader.read(1024)
            if not data:
                return

            message_str = data.decode().strip()

            if not self.is_display:
                self.is_display = True
                asyncio.create_task(self.display.showRealTimeStats()) # Only start displaying information when server receives something from client

            transactionObject = self.parser.parseMessage(message_str)
            if not transactionObject or not self.parser.validateMessage(transactionObject):
                # Invalid data
                error_msg = "Invalid transaction data. Please check your format.\n"
                writer.write(error_msg.encode())
                await writer.drain()
                writer.close()
                await writer.wait_closed()
                return

            point = int(transactionObject.get('accessPoint', -1))  # -1 if non-existent destination point

            #                                                             handlePoint == handleTransaction
            if point in self.queues: # Check if existing access point then allow handlePoint() to do this info
                await self.queues[point].put((transactionObject, writer))  # Add to queue and let each entry/exit points handle this
            else: 
                print(f"[ERROR] No handler found for DestPoint {point}")
                writer.write(f"Invalid destination point: {point}".encode())
                await writer.drain()

        except asyncio.CancelledError:
            pass
        except Exception as e:
            print(f"Error: {e}")


# =========================================================
#   MAIN SERVER ENTRY POINT
# =========================================================

async def main():
    # Ask for host and port for connection
    host = input("HOST: ")
    port = input("PORT: ")

    # Instantiate modules
    toll_calculator = TollCalculator()
    statistics_module = StatisticsModule()
    vehicle_tracker = VehicleTracker(statistics_module)
    message_parser = MessageParser()
    display_console = DisplayConsole(vehicle_tracker, statistics_module)
    message_handler = MessageHandler(toll_calculator)

    # Create ConnectionManager
    manager = ConnectionManager(
        host=host,
        port=int(port),
        parser=message_parser,
        handler=message_handler,
        vehicleTracker=vehicle_tracker,
        display=display_console
    )

    await manager.startServer()

if __name__ == "__main__":
    asyncio.run(main())
