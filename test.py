# sudo apt install pcscd pcsc-tools python3-pyscard
# sudo systemctl enable --now pcscd
# lsusb | grep -i "advanced card"   # should list the ACR1252
# pcsc_scan                          # should name the reader; tap a card and it prints a card ATR


import time
from smartcard.System import readers
from smartcard.util import toHexString
from smartcard.Exceptions import NoCardException, CardConnectionException

# 1. Detect the ACR1252 reader
available_readers = readers()
if not available_readers:
    print("No smartcard readers found. Check that pcscd is running.")
    exit(1)

# The ACR1252 exposes two interfaces (PICC for contactless, SAM for contact).
# We want the PICC (contactless) interface.
reader = next((r for r in available_readers if "PICC" in str(r)), available_readers[0])
print(f"Using reader: {reader}")
print("Tap an NFC tag (Ctrl+C to exit)...")

# Standard PC/SC APDU command to get the UID of a contactless card/tag
GET_UID = [0xFF, 0xCA, 0x00, 0x00, 0x00]

while True:
    try:
        connection = reader.createConnection()
        connection.connect()
        
        data, sw1, sw2 = connection.transmit(GET_UID)
        if (sw1, sw2) == (0x90, 0x00):
            uid = toHexString(data).replace(" ", "")
            print(f"Tag detected! UID: {uid}")
        else:
            print(f"Read error. Status words: {hex(sw1)} {hex(sw2)}")
            
        # Wait briefly so it doesn't spam the console while the tag rests on the reader
        time.sleep(1.5)
        
    except (NoCardException, CardConnectionException):
        # No tag currently on the reader
        time.sleep(0.2)
    except KeyboardInterrupt:
        print("\nExiting...")
        break
