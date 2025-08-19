"""
SaaS application for Crypto ETL Pipeline.
Provides user authentication, subscription management, and API access.
"""

from flask import Flask, request, jsonify, render_template, session, redirect, url_for
from flask_sqlalchemy import SQLAlchemy
from flask_login import LoginManager, UserMixin, login_user, logout_user, login_required, current_user
from werkzeug.security import generate_password_hash, check_password_hash
import stripe
import os
import jwt
import datetime
from functools import wraps
import logging

# Initialize Flask app
app = Flask(__name__)
app.config['SECRET_KEY'] = os.environ.get('SECRET_KEY', 'your-secret-key-here')
app.config['SQLALCHEMY_DATABASE_URI'] = os.environ.get('DATABASE_URL', 'sqlite:///saas.db')
app.config['SQLALCHEMY_TRACK_MODIFICATIONS'] = False

# Initialize extensions
db = SQLAlchemy(app)
login_manager = LoginManager()
login_manager.init_app(app)
login_manager.login_view = 'login'

# Stripe configuration
stripe.api_key = os.environ.get('STRIPE_SECRET_KEY')

# Setup logging
logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)


# Database Models
class User(UserMixin, db.Model):
    """User model for authentication and subscription management."""
    
    id = db.Column(db.Integer, primary_key=True)
    email = db.Column(db.String(120), unique=True, nullable=False)
    password_hash = db.Column(db.String(255), nullable=False)
    first_name = db.Column(db.String(50), nullable=False)
    last_name = db.Column(db.String(50), nullable=False)
    company = db.Column(db.String(100))
    subscription_tier = db.Column(db.String(20), default='free')
    stripe_customer_id = db.Column(db.String(100))
    api_key = db.Column(db.String(255), unique=True)
    is_active = db.Column(db.Boolean, default=True)
    created_at = db.Column(db.DateTime, default=datetime.datetime.utcnow)
    last_login = db.Column(db.DateTime)
    
    def set_password(self, password):
        """Hash and set password."""
        self.password_hash = generate_password_hash(password)
    
    def check_password(self, password):
        """Check password hash."""
        return check_password_hash(self.password_hash, password)
    
    def generate_api_key(self):
        """Generate unique API key."""
        import secrets
        self.api_key = secrets.token_urlsafe(32)
        return self.api_key


class Subscription(db.Model):
    """Subscription model for tracking user subscriptions."""
    
    id = db.Column(db.Integer, primary_key=True)
    user_id = db.Column(db.Integer, db.ForeignKey('user.id'), nullable=False)
    stripe_subscription_id = db.Column(db.String(100), unique=True)
    plan_name = db.Column(db.String(50), nullable=False)
    status = db.Column(db.String(20), default='active')
    current_period_start = db.Column(db.DateTime)
    current_period_end = db.Column(db.DateTime)
    created_at = db.Column(db.DateTime, default=datetime.datetime.utcnow)


class APILog(db.Model):
    """API usage logging model."""
    
    id = db.Column(db.Integer, primary_key=True)
    user_id = db.Column(db.Integer, db.ForeignKey('user.id'), nullable=False)
    endpoint = db.Column(db.String(100), nullable=False)
    method = db.Column(db.String(10), nullable=False)
    status_code = db.Column(db.Integer, nullable=False)
    response_time = db.Column(db.Float)
    timestamp = db.Column(db.DateTime, default=datetime.datetime.utcnow)


# Subscription Plans
SUBSCRIPTION_PLANS = {
    'free': {
        'name': 'Free',
        'price': 0,
        'api_calls_per_month': 1000,
        'data_retention_days': 30,
        'features': ['Basic API access', 'Daily data updates', 'Email support']
    },
    'starter': {
        'name': 'Starter',
        'price': 29,
        'api_calls_per_month': 10000,
        'data_retention_days': 90,
        'features': ['Advanced API access', 'Hourly data updates', 'Priority support', 'Custom alerts']
    },
    'professional': {
        'name': 'Professional',
        'price': 99,
        'api_calls_per_month': 100000,
        'data_retention_days': 365,
        'features': ['Unlimited API access', 'Real-time data', '24/7 support', 'Custom integrations', 'White-label options']
    },
    'enterprise': {
        'name': 'Enterprise',
        'price': 299,
        'api_calls_per_month': -1,  # Unlimited
        'data_retention_days': -1,  # Unlimited
        'features': ['Everything in Professional', 'Dedicated support', 'Custom development', 'SLA guarantees']
    }
}


@login_manager.user_loader
def load_user(user_id):
    """Load user for Flask-Login."""
    return User.query.get(int(user_id))


def require_api_key(f):
    """Decorator to require API key for API endpoints."""
    @wraps(f)
    def decorated_function(*args, **kwargs):
        api_key = request.headers.get('X-API-Key')
        if not api_key:
            return jsonify({'error': 'API key required'}), 401
        
        user = User.query.filter_by(api_key=api_key, is_active=True).first()
        if not user:
            return jsonify({'error': 'Invalid API key'}), 401
        
        # Check subscription limits
        if not check_api_limits(user):
            return jsonify({'error': 'API rate limit exceeded'}), 429
        
        request.current_user = user
        return f(*args, **kwargs)
    return decorated_function


def check_api_limits(user):
    """Check if user has exceeded API limits."""
    plan = SUBSCRIPTION_PLANS.get(user.subscription_tier, SUBSCRIPTION_PLANS['free'])
    monthly_limit = plan['api_calls_per_month']
    
    if monthly_limit == -1:  # Unlimited
        return True
    
    # Count API calls this month
    start_of_month = datetime.datetime.utcnow().replace(day=1, hour=0, minute=0, second=0, microsecond=0)
    api_calls_this_month = APILog.query.filter(
        APILog.user_id == user.id,
        APILog.timestamp >= start_of_month
    ).count()
    
    return api_calls_this_month < monthly_limit


def log_api_call(user_id, endpoint, method, status_code, response_time=None):
    """Log API call for usage tracking."""
    log_entry = APILog(
        user_id=user_id,
        endpoint=endpoint,
        method=method,
        status_code=status_code,
        response_time=response_time
    )
    db.session.add(log_entry)
    db.session.commit()


# Routes
@app.route('/')
def index():
    """Landing page."""
    return render_template('index.html', plans=SUBSCRIPTION_PLANS)


@app.route('/register', methods=['GET', 'POST'])
def register():
    """User registration."""
    if request.method == 'POST':
        data = request.get_json()
        
        # Check if user already exists
        if User.query.filter_by(email=data['email']).first():
            return jsonify({'error': 'Email already registered'}), 400
        
        # Create new user
        user = User(
            email=data['email'],
            first_name=data['first_name'],
            last_name=data['last_name'],
            company=data.get('company', '')
        )
        user.set_password(data['password'])
        user.generate_api_key()
        
        db.session.add(user)
        db.session.commit()
        
        # Log in user
        login_user(user)
        
        return jsonify({
            'message': 'Registration successful',
            'api_key': user.api_key
        }), 201
    
    return render_template('register.html')


@app.route('/login', methods=['GET', 'POST'])
def login():
    """User login."""
    if request.method == 'POST':
        data = request.get_json()
        user = User.query.filter_by(email=data['email']).first()
        
        if user and user.check_password(data['password']):
            login_user(user)
            user.last_login = datetime.datetime.utcnow()
            db.session.commit()
            
            return jsonify({
                'message': 'Login successful',
                'api_key': user.api_key
            })
        
        return jsonify({'error': 'Invalid credentials'}), 401
    
    return render_template('login.html')


@app.route('/logout')
@login_required
def logout():
    """User logout."""
    logout_user()
    return redirect(url_for('index'))


@app.route('/dashboard')
@login_required
def dashboard():
    """User dashboard."""
    # Get user's API usage
    start_of_month = datetime.datetime.utcnow().replace(day=1, hour=0, minute=0, second=0, microsecond=0)
    api_calls_this_month = APILog.query.filter(
        APILog.user_id == current_user.id,
        APILog.timestamp >= start_of_month
    ).count()
    
    plan = SUBSCRIPTION_PLANS.get(current_user.subscription_tier, SUBSCRIPTION_PLANS['free'])
    
    return render_template('dashboard.html', 
                         user=current_user, 
                         plan=plan,
                         api_calls=api_calls_this_month)


@app.route('/api/crypto/prices', methods=['GET'])
@require_api_key
def get_crypto_prices():
    """API endpoint to get crypto prices."""
    import time
    start_time = time.time()
    
    try:
        # Import ETL modules
        from etl.extract import fetch_markets
        from etl.transform import transform
        
        # Fetch and transform data
        raw_data = fetch_markets()
        df = transform(raw_data)
        
        # Convert to JSON
        result = df.to_dict('records')
        
        # Log API call
        response_time = time.time() - start_time
        log_api_call(
            user_id=request.current_user.id,
            endpoint='/api/crypto/prices',
            method='GET',
            status_code=200,
            response_time=response_time
        )
        
        return jsonify({
            'data': result,
            'timestamp': datetime.datetime.utcnow().isoformat(),
            'count': len(result)
        })
        
    except Exception as e:
        logger.error(f"API error: {e}")
        
        # Log failed API call
        response_time = time.time() - start_time
        log_api_call(
            user_id=request.current_user.id,
            endpoint='/api/crypto/prices',
            method='GET',
            status_code=500,
            response_time=response_time
        )
        
        return jsonify({'error': 'Internal server error'}), 500


@app.route('/api/crypto/predictions', methods=['GET'])
@require_api_key
def get_crypto_predictions():
    """API endpoint to get crypto price predictions."""
    import time
    start_time = time.time()
    
    try:
        symbol = request.args.get('symbol', 'BTC')
        days = int(request.args.get('days', 7))
        
        # Import ML modules
        from ml.price_prediction import make_predictions
        from etl.extract import fetch_markets
        from etl.transform import transform
        
        # Get historical data
        raw_data = fetch_markets()
        df = transform(raw_data)
        
        # Make predictions
        predictions = make_predictions(df, [symbol], days)
        
        # Log API call
        response_time = time.time() - start_time
        log_api_call(
            user_id=request.current_user.id,
            endpoint='/api/crypto/predictions',
            method='GET',
            status_code=200,
            response_time=response_time
        )
        
        return jsonify({
            'predictions': predictions.get(symbol, {}),
            'timestamp': datetime.datetime.utcnow().isoformat()
        })
        
    except Exception as e:
        logger.error(f"Prediction API error: {e}")
        
        # Log failed API call
        response_time = time.time() - start_time
        log_api_call(
            user_id=request.current_user.id,
            endpoint='/api/crypto/predictions',
            method='GET',
            status_code=500,
            response_time=response_time
        )
        
        return jsonify({'error': 'Internal server error'}), 500


@app.route('/subscribe', methods=['POST'])
@login_required
def create_subscription():
    """Create Stripe subscription."""
    try:
        data = request.get_json()
        plan_id = data.get('plan_id')
        
        if plan_id not in SUBSCRIPTION_PLANS:
            return jsonify({'error': 'Invalid plan'}), 400
        
        plan = SUBSCRIPTION_PLANS[plan_id]
        
        if plan['price'] == 0:
            # Free plan - no Stripe needed
            current_user.subscription_tier = plan_id
            db.session.commit()
            return jsonify({'message': 'Subscription updated'})
        
        # Create Stripe checkout session
        checkout_session = stripe.checkout.Session.create(
            customer_email=current_user.email,
            payment_method_types=['card'],
            line_items=[{
                'price_data': {
                    'currency': 'usd',
                    'product_data': {
                        'name': f"Crypto ETL {plan['name']} Plan",
                    },
                    'unit_amount': plan['price'] * 100,  # Stripe uses cents
                },
                'quantity': 1,
            }],
            mode='subscription',
            success_url=request.host_url + 'dashboard?success=true',
            cancel_url=request.host_url + 'dashboard?canceled=true',
        )
        
        return jsonify({'checkout_url': checkout_session.url})
        
    except Exception as e:
        logger.error(f"Subscription error: {e}")
        return jsonify({'error': 'Subscription creation failed'}), 500


@app.route('/webhook/stripe', methods=['POST'])
def stripe_webhook():
    """Handle Stripe webhooks."""
    payload = request.get_data(as_text=True)
    sig_header = request.headers.get('Stripe-Signature')
    
    try:
        event = stripe.Webhook.construct_event(
            payload, sig_header, os.environ.get('STRIPE_WEBHOOK_SECRET')
        )
    except ValueError as e:
        return jsonify({'error': 'Invalid payload'}), 400
    except stripe.error.SignatureVerificationError as e:
        return jsonify({'error': 'Invalid signature'}), 400
    
    # Handle the event
    if event['type'] == 'checkout.session.completed':
        session = event['data']['object']
        handle_checkout_completed(session)
    elif event['type'] == 'customer.subscription.updated':
        subscription = event['data']['object']
        handle_subscription_updated(subscription)
    elif event['type'] == 'customer.subscription.deleted':
        subscription = event['data']['object']
        handle_subscription_deleted(subscription)
    
    return jsonify({'status': 'success'})


def handle_checkout_completed(session):
    """Handle completed checkout session."""
    customer_email = session['customer_details']['email']
    user = User.query.filter_by(email=customer_email).first()
    
    if user:
        # Update user subscription
        user.stripe_customer_id = session['customer']
        user.subscription_tier = 'starter'  # Default to starter for paid plans
        db.session.commit()


def handle_subscription_updated(subscription):
    """Handle subscription updates."""
    customer_id = subscription['customer']
    user = User.query.filter_by(stripe_customer_id=customer_id).first()
    
    if user:
        # Update subscription status
        if subscription['status'] == 'active':
            user.subscription_tier = 'starter'  # Could be determined by price
        else:
            user.subscription_tier = 'free'
        db.session.commit()


def handle_subscription_deleted(subscription):
    """Handle subscription cancellations."""
    customer_id = subscription['customer']
    user = User.query.filter_by(stripe_customer_id=customer_id).first()
    
    if user:
        user.subscription_tier = 'free'
        db.session.commit()


if __name__ == '__main__':
    # Create database tables
    with app.app_context():
        db.create_all()
    
    # Run the app
    app.run(debug=True, host='0.0.0.0', port=5000)
