import ipaddress

addr = input("Please enter IP address: ")
mask = input("Please enter subnet mask: ")
print(ipaddress.IPv4Interface(f'{addr}/{mask}').network.broadcast_address)