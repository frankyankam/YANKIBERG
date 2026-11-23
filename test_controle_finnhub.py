from adaptateur_finnhub import controler

print(controler({"s": "AAPL", "p": 230.5, "v": 100, "t": 1}))
print(controler({"s": "AAPL", "v": 100, "t": 1}))
print(controler({"s": "AAPL", "p": "abc", "v": 100, "t": 1}))
print(controler({"s": "AAPL", "p": 0, "v": 100, "t": 1}))
print(controler({"s": "AAPL", "p": 230.5, "v": 0, "t": 1}))