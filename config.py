class Config:
    symbol: str
    interval: float
    updateSpeed: float
    
    def __init__(self, symbol:str, interval:float, updateSpeed: float):
        self.symbol = symbol
        self.interval = interval
        self.updateSpeed = updateSpeed
        
    
    
    