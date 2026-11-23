from adaptateur_binance import controler

print(controler({"s": "BTCUSDT", "t": 1, "p": "100", "q": "0.5", "T": 1, "m": False}))
print(controler({"s": "BTCUSDT", "t": 1, "q": "0.5", "T": 1, "m": False}))
print(controler({"s": "BTCUSDT", "t": 1, "p": "abc", "q": "0.5", "T": 1, "m": False}))
print(controler({"s": "BTCUSDT", "t": 1, "p": "0", "q": "0.5", "T": 1, "m": False}))
print(controler({"s": "BTCUSDT", "t": 1, "p": "100", "q": "-2", "T": 1, "m": False}))