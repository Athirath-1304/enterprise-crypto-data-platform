"""
Machine Learning module for crypto price prediction.
Implements LSTM and Prophet models for price forecasting.
"""

import pandas as pd
import numpy as np
from datetime import datetime, timedelta
from typing import Dict, List, Tuple, Optional
import logging
import joblib
import os

# ML Libraries
from sklearn.preprocessing import MinMaxScaler
from sklearn.metrics import mean_squared_error, mean_absolute_error
import tensorflow as tf
from tensorflow.keras.models import Sequential, load_model
from tensorflow.keras.layers import LSTM, Dense, Dropout
from tensorflow.keras.optimizers import Adam
from prophet import Prophet
import warnings
warnings.filterwarnings('ignore')

logger = logging.getLogger(__name__)


class CryptoPricePredictor:
    """Crypto price prediction using multiple ML models."""
    
    def __init__(self, model_dir: str = "models"):
        """
        Initialize price predictor.
        
        Args:
            model_dir: Directory to save/load models
        """
        self.model_dir = model_dir
        self.lstm_model = None
        self.prophet_model = None
        self.scaler = MinMaxScaler()
        self.sequence_length = 60  # Days of historical data for LSTM
        
        # Create model directory
        os.makedirs(model_dir, exist_ok=True)
        
    def prepare_lstm_data(self, df: pd.DataFrame, symbol: str) -> Tuple[np.ndarray, np.ndarray]:
        """
        Prepare data for LSTM model.
        
        Args:
            df: DataFrame with price data
            symbol: Cryptocurrency symbol
            
        Returns:
            Tuple of (X, y) arrays for training
        """
        # Filter data for specific symbol
        symbol_data = df[df['symbol'] == symbol].copy()
        symbol_data = symbol_data.sort_values('last_updated')
        
        # Use price and volume as features
        features = symbol_data[['price', 'volume_24h']].values
        
        # Scale features
        scaled_features = self.scaler.fit_transform(features)
        
        X, y = [], []
        for i in range(self.sequence_length, len(scaled_features)):
            X.append(scaled_features[i-self.sequence_length:i])
            y.append(scaled_features[i, 0])  # Predict price
            
        return np.array(X), np.array(y)
    
    def build_lstm_model(self, input_shape: Tuple[int, int]) -> Sequential:
        """
        Build LSTM model architecture.
        
        Args:
            input_shape: Shape of input data (sequence_length, features)
            
        Returns:
            Compiled LSTM model
        """
        model = Sequential([
            LSTM(50, return_sequences=True, input_shape=input_shape),
            Dropout(0.2),
            LSTM(50, return_sequences=False),
            Dropout(0.2),
            Dense(25),
            Dense(1)
        ])
        
        model.compile(
            optimizer=Adam(learning_rate=0.001),
            loss='mse',
            metrics=['mae']
        )
        
        return model
    
    def train_lstm_model(self, df: pd.DataFrame, symbol: str, epochs: int = 100) -> Dict:
        """
        Train LSTM model for price prediction.
        
        Args:
            df: DataFrame with price data
            symbol: Cryptocurrency symbol
            epochs: Number of training epochs
            
        Returns:
            Training history and metrics
        """
        try:
            # Prepare data
            X, y = self.prepare_lstm_data(df, symbol)
            
            if len(X) < 100:
                logger.warning(f"Insufficient data for {symbol}: {len(X)} samples")
                return {"success": False, "error": "Insufficient data"}
            
            # Split data
            split = int(0.8 * len(X))
            X_train, X_test = X[:split], X[split:]
            y_train, y_test = y[:split], y[split:]
            
            # Build and train model
            self.lstm_model = self.build_lstm_model((X.shape[1], X.shape[2]))
            
            history = self.lstm_model.fit(
                X_train, y_train,
                epochs=epochs,
                batch_size=32,
                validation_data=(X_test, y_test),
                verbose=0
            )
            
            # Evaluate model
            y_pred = self.lstm_model.predict(X_test)
            
            # Inverse transform predictions
            y_pred_original = self.scaler.inverse_transform(
                np.concatenate([y_pred, np.zeros((len(y_pred), 1))], axis=1)
            )[:, 0]
            y_test_original = self.scaler.inverse_transform(
                np.concatenate([y_test.reshape(-1, 1), np.zeros((len(y_test), 1))], axis=1)
            )[:, 0]
            
            # Calculate metrics
            mse = mean_squared_error(y_test_original, y_pred_original)
            mae = mean_absolute_error(y_test_original, y_pred_original)
            rmse = np.sqrt(mse)
            
            # Save model
            model_path = os.path.join(self.model_dir, f"lstm_{symbol.lower()}.h5")
            self.lstm_model.save(model_path)
            
            # Save scaler
            scaler_path = os.path.join(self.model_dir, f"scaler_{symbol.lower()}.pkl")
            joblib.dump(self.scaler, scaler_path)
            
            logger.info(f"LSTM model trained for {symbol}: RMSE={rmse:.2f}, MAE={mae:.2f}")
            
            return {
                "success": True,
                "symbol": symbol,
                "mse": mse,
                "mae": mae,
                "rmse": rmse,
                "history": history.history
            }
            
        except Exception as e:
            logger.error(f"Error training LSTM model for {symbol}: {e}")
            return {"success": False, "error": str(e)}
    
    def train_prophet_model(self, df: pd.DataFrame, symbol: str) -> Dict:
        """
        Train Prophet model for price prediction.
        
        Args:
            df: DataFrame with price data
            symbol: Cryptocurrency symbol
            
        Returns:
            Training results
        """
        try:
            # Filter data for specific symbol
            symbol_data = df[df['symbol'] == symbol].copy()
            symbol_data = symbol_data.sort_values('last_updated')
            
            # Prepare data for Prophet
            prophet_data = symbol_data[['last_updated', 'price']].copy()
            prophet_data.columns = ['ds', 'y']
            
            if len(prophet_data) < 30:
                logger.warning(f"Insufficient data for Prophet {symbol}: {len(prophet_data)} samples")
                return {"success": False, "error": "Insufficient data"}
            
            # Create and train Prophet model
            self.prophet_model = Prophet(
                yearly_seasonality=True,
                weekly_seasonality=True,
                daily_seasonality=True,
                changepoint_prior_scale=0.05
            )
            
            self.prophet_model.fit(prophet_data)
            
            # Make predictions for evaluation
            future = self.prophet_model.make_future_dataframe(periods=7)
            forecast = self.prophet_model.predict(future)
            
            # Calculate metrics
            actual = prophet_data['y'].values
            predicted = forecast['yhat'][:len(actual)].values
            
            mse = mean_squared_error(actual, predicted)
            mae = mean_absolute_error(actual, predicted)
            rmse = np.sqrt(mse)
            
            # Save model
            model_path = os.path.join(self.model_dir, f"prophet_{symbol.lower()}.pkl")
            joblib.dump(self.prophet_model, model_path)
            
            logger.info(f"Prophet model trained for {symbol}: RMSE={rmse:.2f}, MAE={mae:.2f}")
            
            return {
                "success": True,
                "symbol": symbol,
                "mse": mse,
                "mae": mae,
                "rmse": rmse
            }
            
        except Exception as e:
            logger.error(f"Error training Prophet model for {symbol}: {e}")
            return {"success": False, "error": str(e)}
    
    def predict_lstm(self, df: pd.DataFrame, symbol: str, days: int = 7) -> List[float]:
        """
        Make price predictions using LSTM model.
        
        Args:
            df: DataFrame with price data
            symbol: Cryptocurrency symbol
            days: Number of days to predict
            
        Returns:
            List of predicted prices
        """
        try:
            # Load model if not loaded
            if self.lstm_model is None:
                model_path = os.path.join(self.model_dir, f"lstm_{symbol.lower()}.h5")
                if os.path.exists(model_path):
                    self.lstm_model = load_model(model_path)
                else:
                    raise ValueError(f"LSTM model not found for {symbol}")
            
            # Load scaler
            scaler_path = os.path.join(self.model_dir, f"scaler_{symbol.lower()}.pkl")
            if os.path.exists(scaler_path):
                self.scaler = joblib.load(scaler_path)
            
            # Prepare recent data
            symbol_data = df[df['symbol'] == symbol].copy()
            symbol_data = symbol_data.sort_values('last_updated')
            recent_data = symbol_data[['price', 'volume_24h']].tail(self.sequence_length).values
            
            # Scale data
            scaled_data = self.scaler.transform(recent_data)
            
            predictions = []
            current_sequence = scaled_data.copy()
            
            for _ in range(days):
                # Reshape for prediction
                X = current_sequence.reshape(1, self.sequence_length, 2)
                
                # Make prediction
                pred = self.lstm_model.predict(X, verbose=0)[0, 0]
                predictions.append(pred)
                
                # Update sequence for next prediction
                new_row = np.array([[pred, current_sequence[-1, 1]]])
                current_sequence = np.vstack([current_sequence[1:], new_row])
            
            # Inverse transform predictions
            predictions_original = self.scaler.inverse_transform(
                np.concatenate([np.array(predictions).reshape(-1, 1), 
                              np.zeros((len(predictions), 1))], axis=1)
            )[:, 0]
            
            return predictions_original.tolist()
            
        except Exception as e:
            logger.error(f"Error making LSTM predictions for {symbol}: {e}")
            return []
    
    def predict_prophet(self, df: pd.DataFrame, symbol: str, days: int = 7) -> List[float]:
        """
        Make price predictions using Prophet model.
        
        Args:
            df: DataFrame with price data
            symbol: Cryptocurrency symbol
            days: Number of days to predict
            
        Returns:
            List of predicted prices
        """
        try:
            # Load model if not loaded
            if self.prophet_model is None:
                model_path = os.path.join(self.model_dir, f"prophet_{symbol.lower()}.pkl")
                if os.path.exists(model_path):
                    self.prophet_model = joblib.load(model_path)
                else:
                    raise ValueError(f"Prophet model not found for {symbol}")
            
            # Create future dataframe
            future = self.prophet_model.make_future_dataframe(periods=days)
            
            # Make predictions
            forecast = self.prophet_model.predict(future)
            
            # Get predictions for the requested days
            predictions = forecast['yhat'].tail(days).values.tolist()
            
            return predictions
            
        except Exception as e:
            logger.error(f"Error making Prophet predictions for {symbol}: {e}")
            return []
    
    def ensemble_predict(self, df: pd.DataFrame, symbol: str, days: int = 7) -> Dict:
        """
        Make ensemble predictions using both LSTM and Prophet models.
        
        Args:
            df: DataFrame with price data
            symbol: Cryptocurrency symbol
            days: Number of days to predict
            
        Returns:
            Dictionary with predictions from both models
        """
        lstm_predictions = self.predict_lstm(df, symbol, days)
        prophet_predictions = self.predict_prophet(df, symbol, days)
        
        # Calculate ensemble (simple average)
        ensemble_predictions = []
        if lstm_predictions and prophet_predictions:
            for lstm_pred, prophet_pred in zip(lstm_predictions, prophet_predictions):
                ensemble_predictions.append((lstm_pred + prophet_pred) / 2)
        
        return {
            "symbol": symbol,
            "lstm_predictions": lstm_predictions,
            "prophet_predictions": prophet_predictions,
            "ensemble_predictions": ensemble_predictions,
            "current_price": df[df['symbol'] == symbol]['price'].iloc[-1] if not df[df['symbol'] == symbol].empty else None
        }


def train_all_models(df: pd.DataFrame, symbols: List[str]) -> Dict:
    """
    Train models for all symbols.
    
    Args:
        df: DataFrame with price data
        symbols: List of cryptocurrency symbols
        
    Returns:
        Training results for all models
    """
    predictor = CryptoPricePredictor()
    results = {}
    
    for symbol in symbols:
        logger.info(f"Training models for {symbol}")
        
        # Train LSTM
        lstm_result = predictor.train_lstm_model(df, symbol)
        results[f"{symbol}_lstm"] = lstm_result
        
        # Train Prophet
        prophet_result = predictor.train_prophet_model(df, symbol)
        results[f"{symbol}_prophet"] = prophet_result
    
    return results


def make_predictions(df: pd.DataFrame, symbols: List[str], days: int = 7) -> Dict:
    """
    Make predictions for all symbols.
    
    Args:
        df: DataFrame with price data
        symbols: List of cryptocurrency symbols
        days: Number of days to predict
        
    Returns:
        Predictions for all symbols
    """
    predictor = CryptoPricePredictor()
    predictions = {}
    
    for symbol in symbols:
        logger.info(f"Making predictions for {symbol}")
        predictions[symbol] = predictor.ensemble_predict(df, symbol, days)
    
    return predictions


if __name__ == "__main__":
    # Example usage
    import logging
    
    # Setup logging
    logging.basicConfig(level=logging.INFO)
    
    # Sample data
    dates = pd.date_range(start='2024-01-01', end='2024-12-31', freq='D')
    sample_data = []
    
    for date in dates:
        sample_data.append({
            'symbol': 'BTC',
            'price': 45000 + np.random.normal(0, 1000),
            'volume_24h': 25000000000 + np.random.normal(0, 5000000000),
            'market_cap': 850000000000,
            'price_change_24h': np.random.normal(0, 5),
            'last_updated': date,
            'ingestion_date': date.strftime('%Y-%m-%d')
        })
    
    df = pd.DataFrame(sample_data)
    
    # Train models
    results = train_all_models(df, ['BTC'])
    print("Training results:", results)
    
    # Make predictions
    predictions = make_predictions(df, ['BTC'], days=7)
    print("Predictions:", predictions)
