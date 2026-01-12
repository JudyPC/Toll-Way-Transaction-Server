import socket
import time
import json
import random
import string
import os
import asyncio
from datetime import datetime

# =========================================================
#   DISPLAY TRACKER
# =========================================================

class DisplayTracker:
    """
    Purpose:
        Displays current generated vehicles and stores relevant information
    """
    def __init__(self):
        self.entered_vehicles = []
        self.exited_vehicles = []
        self.count_generated = 0

    def addGeneratedVehicleCount(self):
        self.count_generated += 1

    async def trackVehicle(self, status, plate):
        list_lock = asyncio.Lock()
        async with list_lock:
            if status == "Entry":
                self.entered_vehicles.append(plate)
            else:
                self.exited_vehicles.append(plate)

    async def displayVehicleCount(self, num): # Prints the number of vehicles generated every 5 seconds.
        while True:
            time = datetime.now().strftime("%H:%M:%S")
            print(f"======================== DEVICE # {num} ========================")
            print(f"[{time}] Total vehicles generated so far:         {self.count_generated}")
            print(f"           Current Entered Vehicles by Toll Booths: {len(self.entered_vehicles)}")
            print(f"           Current Exited Vehicles by Toll Booths:  {len(self.exited_vehicles)}")
            print(f"============================================================")
            await asyncio.sleep(5)


# =========================================================
#   SENSOR READER
# =========================================================

class SensorReader:
    """
    Purpose:
        Interact with vehicle sensors (or simulate them).
    """
    def vehicleDetected(self) -> bool:
        return True

    def getPlateNumber(self) -> str:
        letters = ''.join(random.choices(string.ascii_uppercase, k=3))
        digits = ''.join(random.choices(string.digits, k=4))
        return f"{letters}-{digits}"


# =========================================================
#   CLIENT MESSENGER
# =========================================================

class ClientMessenger:
    """
    Purpose:
        Handles network communication with the server.
    """
    def __init__(self, host="127.0.0.1", port=12345, device=1):
        self.host = host
        self.port = port
        self.num = device

    def createTransactionMessage(self,
                                 messageType: str,
                                 plateNumber: str,
                                 accessPoint: int,
                                 kilometerMark: int,
                                 tollBooth: int,
                                 tollFare: int) -> str:
        """
        Example structure for the message:
        {
          "messageType": "Entry",
          "plateNumber": "ABC-1234",
          "timeStamp": "2025-03-17 10:00:00",
          "accessPoint": 2,
          "kilometerMark": 0,
          "tollBooth": 1,
          "tollFare": 150
        }
        """
        now_str = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
        msg = {
            "messageType": messageType,
            "plateNumber": plateNumber,
            "timeStamp": now_str,
            "accessPoint": accessPoint,
            "kilometerMark": kilometerMark,
            "tollBooth": tollBooth,
            "tollFare": tollFare,
            "device": self.num
        }
        return json.dumps(msg)

    async def sendMessageToServer(self, message: str) -> str:
        """
        Establishes a connection, sends the message, receives a response, then closes.
        """
        # Establish connection
        response_data = ""
        reader, writer = await asyncio.open_connection(self.host, self.port) 

        #Send message
        writer.write(message.encode())
        await writer.drain()

        # Receive response
        response_data = await reader.read(1024)
        decoded_content = response_data.decode()

        # Close connection
        writer.close()
        await writer.wait_closed()

        return decoded_content


# =========================================================
#   CLIENT CONTROLLER
# =========================================================

class ClientController:
    """
    Purpose:
        Orchestrates the entire client operation: reading from the sensor,
        building messages, sending them, and handling responses.
    """

    def __init__(self, tracker: DisplayTracker):
        self.sensor = SensorReader()
        self.tracker = tracker
        self.log_folder = "point_logs"
        os.makedirs(self.log_folder, exist_ok=True)

    async def generateLog(self, content: str, point: int, booth: int):
        filename = os.path.join(self.log_folder, f"point_{point}-{booth}.txt")
        async with asyncio.Lock():
            with open(filename, "a") as f:
                f.write(content)

    async def generateVehicles(self, toll_queues):
        while True:
            for _ in range(20):  # Generate 20 vehicles per second
                asyncio.create_task(self.initiateEntry(toll_queues))
                self.tracker.addGeneratedVehicleCount() # + 1 vehicle count 
            await asyncio.sleep(1)

    async def initiateEntry(self, toll_queues):
        if self.sensor.vehicleDetected():
            plate = self.sensor.getPlateNumber()
            access_point = random.randint(1, 18)         # Entry/Exit Point
            kilometer_mark = random.choice([0, 25, 50])  # Example partial distance

            highway_time = random.randint(10, 20)    # Time in highway
            send_event = asyncio.Event()

            message = {
                "AccessPoint": access_point,
                "Status": "Entry",
                "PlateNumber": plate,
                "KilometerMark": kilometer_mark,
                "Event": send_event
            }
            
            await toll_queues[access_point].put((message, "Entry")) # Add message to queue
            await send_event.wait() # Wait for it to enter highway before starting timer

            await asyncio.sleep(highway_time) # Time before it exits
            await self.initiateExit(plate, toll_queues, access_point) # Let vehicle exit now

    async def initiateExit(self, plate_no, toll_queues, entry):
        """
        For demonstration, the exit might simulate the same plate returning,
        but in a real scenario you'd track the same plate from 'entry'.
        """
        if self.sensor.vehicleDetected():
            access_point = entry
            while access_point == entry: #make sure not same as entry point
                access_point = random.randint(1, 18)
            kilometer_mark = random.choice([75, 100, 125, 150, 200])  # Some random exit points

            message = {
                "AccessPoint": access_point,
                "Status": "Exit",
                "PlateNumber": plate_no,
                "KilometerMark": kilometer_mark,
            }

            await toll_queues[access_point].put((message, "Exit")) #Add this to queue            

    async def handleServerResponse(self, responseData: str, point: int, booth: int):
        await self.generateLog(responseData, point, booth)


# =========================================================
#   HANDLE QUEUES
# =========================================================

class HandleQueues:
    """
    Purpose:
        Handles queues and gives to available toll booth 
    """
    def __init__(self, tracker: DisplayTracker, messenger: ClientMessenger, controller: ClientController):
        self.tracker = tracker
        self.messenger = messenger
        self.controller = controller

    async def handlePoints(self, point: int, booth: int, toll_queues: dict):
        available_booths = {} # Toll Booths for this entry/exit point
        half = booth // 2 # Get half -- first half for entry then other half for exit
        entry_queue = asyncio.Queue()
        exit_queue = asyncio.Queue()

        for i in range(1, booth + 1):
            available_booths[i] = asyncio.Event() # Make them as event so they can alert if they are available or not
            available_booths[i].set()  # Assign them as available first

        # Create queues for this entry/exit point
        asyncio.create_task(self.processQueue(entry_queue, range(1, half + 1), available_booths)) 
        asyncio.create_task(self.processQueue(exit_queue, range(half + 1, booth + 1), available_booths))

        while True:
            vehicle_info, status = await toll_queues[point].get()
                
            if status == "Entry":
                await entry_queue.put((vehicle_info))  # Add to entry queue
            else:
                await exit_queue.put((vehicle_info))  # Add to exit queue

            toll_queues[point].task_done()  # Mark as done for next

    async def processQueue(self, queueueueue, booth_range, available_booths):
        while True:
            vehicle_info = await queueueueue.get() 
            assigned = None
            
            while assigned is None: # Check if there are available booth to accommodate this
                for i in booth_range:
                    if available_booths[i].is_set(): # Check if available
                        assigned = i
                        available_booths[i].clear() # Make it busy
                        break
                
                if assigned is None:
                    await asyncio.sleep(0.5) # Retry until there is available

            asyncio.create_task(self.processTollBooth(vehicle_info, assigned, available_booths))

    async def processTollBooth(self,
                               info: dict, 
                               toll: int, 
                               event: dict): # Dictionary of asyncio.Event()
        try:
            event[toll].clear() #show that this booth is busy
            transcript = ""
            access_point = info['AccessPoint']
            status = info['Status']
            plate_no = info['PlateNumber']
            kilometer_mark = info['KilometerMark']
            
            await self.tracker.trackVehicle(status, plate_no) # Update tracker

            for_exit_event = None
            if "Event" in info and info['Event']:
                for_exit_event = info.pop("Event", None) # Get this event
                
            money = self.assignFares(access_point) # Get money

            message = self.messenger.createTransactionMessage(
                messageType=status,
                plateNumber=plate_no,
                accessPoint=access_point,
                kilometerMark=kilometer_mark,
                tollBooth=toll,
                tollFare=money
            )

            response = await self.messenger.sendMessageToServer(message)

            if for_exit_event:
                for_exit_event.set()
            
            await self.controller.handleServerResponse(response, access_point, toll)
            await asyncio.sleep(3) # "Process" time per toll booth

        except Exception as e:
            print(f"[ERROR] {plate_no} POINT {access_point}-{toll}: {e}")    

        finally:
            event[toll].set() # Mark task as done and available

    def assignFares(self, point):
        if point in [3, 4, 5, 9, 11, 12]:
            return 100
        elif point in [2, 8, 13, 16, 17]:
            return 150
        elif point in [6, 7, 10, 14, 15]:
            return 200
        elif point in [1, 18]:
            return 300
        else:
            return 0


# =========================================================
#   DEMO / MAIN
# =========================================================

async def main():
    device = input("DEVICE NUMBER: ")
    host = input("HOST: ")
    port = input("PORT: ")
    
    messenger = ClientMessenger(host=host, port=int(port), device=device)
    tracker = DisplayTracker()
    controller = ClientController(tracker)
    handler = HandleQueues(tracker, messenger, controller)

    loop = asyncio.get_event_loop()
    generate = None
    queues = {}
    command = ""
    track = False

    for i in range(1, 19):
        queues[i] = asyncio.Queue() # Create queues for each entry/exit point
        booth = 4
        if i == 1 or i == 18:
            booth = 6
        asyncio.create_task(handler.handlePoints(i, booth, queues))

    print(f"CONNECTED TO {host} on PORT {port}\n\n")
    print("[COMMANDS]")
    print(" Type \"Start\" to Begin Operations")
    print(" Type \"Stop\" to Pause Generating of Vehicles")
    print(" Type \"Quit\" to Terminate Program")
    print("Note: The program will display number of vehicles generated every 5 seconds\n")

    while True:
        command = await loop.run_in_executor(None, input)
        if command.lower() == "start":
            if not track:
                track = True
                asyncio.create_task(tracker.displayVehicleCount(device))
            if generate is None or generate.done():
                generate = asyncio.create_task(controller.generateVehicles(queues))
            
        elif command.lower() == "stop":
            if generate:
                generate.cancel()
                generate = None

        elif command.lower() == "quit":
            if generate:
                generate.cancel()
            break
        else:
            print("[ERROR] Commands available are: Start, Stop, Quit")

if __name__ == "__main__":
    asyncio.run(main())