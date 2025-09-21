#!/usr/bin/env python3
"""
Mock RandomUser API Service
Generates fake user data matching the RandomUser.me API schema
"""

import json
import random
import uuid
from datetime import datetime, timedelta
from flask import Flask, request, jsonify
import hashlib

app = Flask(__name__)

# Sample data pools
FIRST_NAMES_MALE = ["James", "John", "Robert", "Michael", "William", "David", "Richard", "Charles", "Joseph", "Thomas", "Christopher", "Daniel", "Paul", "Mark", "Donald", "Steven", "Kenneth", "Andrew", "Joshua", "Kevin"]
FIRST_NAMES_FEMALE = ["Mary", "Patricia", "Jennifer", "Linda", "Elizabeth", "Barbara", "Susan", "Jessica", "Sarah", "Karen", "Nancy", "Lisa", "Betty", "Helen", "Sandra", "Donna", "Carol", "Ruth", "Sharon", "Michelle"]
LAST_NAMES = ["Smith", "Johnson", "Williams", "Brown", "Jones", "Garcia", "Miller", "Davis", "Rodriguez", "Martinez", "Hernandez", "Lopez", "Gonzalez", "Wilson", "Anderson", "Thomas", "Taylor", "Moore", "Jackson", "Martin"]
CITIES = ["New York", "Los Angeles", "Chicago", "Houston", "Phoenix", "Philadelphia", "San Antonio", "San Diego", "Dallas", "San Jose", "Austin", "Jacksonville", "Fort Worth", "Columbus", "Charlotte", "San Francisco", "Indianapolis", "Seattle", "Denver", "Washington"]
STATES = ["Alabama", "Alaska", "Arizona", "Arkansas", "California", "Colorado", "Connecticut", "Delaware", "Florida", "Georgia", "Hawaii", "Idaho", "Illinois", "Indiana", "Iowa", "Kansas", "Kentucky", "Louisiana", "Maine", "Maryland"]
COUNTRIES = ["United States", "Canada", "United Kingdom", "Australia", "Germany", "France", "Spain", "Italy", "Netherlands", "Sweden", "Norway", "Denmark", "Finland", "Ireland", "New Zealand", "Switzerland", "Austria", "Belgium", "Portugal", "Japan"]
STREET_NAMES = ["Main St", "Oak Ave", "Pine St", "Maple Ave", "Cedar St", "Elm St", "Washington Ave", "Park Ave", "Wall St", "2nd St", "3rd St", "4th St", "5th St", "6th St", "7th St", "8th St", "9th St", "10th St", "First Ave", "Second Ave"]
TITLES = ["Mr", "Ms", "Mrs", "Miss", "Dr"]
NATIONALITIES = ["US", "CA", "GB", "AU", "DE", "FR", "ES", "IT", "NL", "SE", "NO", "DK", "FI", "IE", "NZ", "CH", "AT", "BE", "PT", "JP"]

def generate_user():
    """Generate a single user matching RandomUser API schema"""
    gender = random.choice(["male", "female"])
    
    # Name
    if gender == "male":
        first_name = random.choice(FIRST_NAMES_MALE)
    else:
        first_name = random.choice(FIRST_NAMES_FEMALE)
    
    last_name = random.choice(LAST_NAMES)
    title = random.choice(TITLES)
    
    # Location
    street_number = random.randint(1, 9999)
    street_name = random.choice(STREET_NAMES)
    city = random.choice(CITIES)
    state = random.choice(STATES)
    country = random.choice(COUNTRIES)
    postcode = str(random.randint(10000, 99999))
    latitude = f"{random.uniform(-90, 90):.4f}"
    longitude = f"{random.uniform(-180, 180):.4f}"
    
    # Contact
    email = f"{first_name.lower()}.{last_name.lower()}@example.com"
    phone = f"({random.randint(100, 999)}) {random.randint(100, 999)}-{random.randint(1000, 9999)}"
    cell = f"({random.randint(100, 999)}) {random.randint(100, 999)}-{random.randint(1000, 9999)}"
    
    # Login
    username = f"{random.choice(['red', 'blue', 'green', 'yellow', 'purple', 'orange'])}{random.choice(['cat', 'dog', 'bird', 'fish', 'lion', 'tiger'])}{random.randint(100, 999)}"
    password = f"{random.choice(['password', 'secret', 'admin', 'user', 'test'])}{random.randint(10, 99)}"
    salt = ''.join(random.choices('abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789', k=8))
    
    # Generate hashes
    password_salt = password + salt
    md5_hash = hashlib.md5(password_salt.encode()).hexdigest()
    sha1_hash = hashlib.sha1(password_salt.encode()).hexdigest()
    sha256_hash = hashlib.sha256(password_salt.encode()).hexdigest()
    
    # Dates
    birth_date = datetime.now() - timedelta(days=random.randint(18*365, 80*365))
    age = int((datetime.now() - birth_date).days / 365.25)
    
    registered_date = datetime.now() - timedelta(days=random.randint(1*365, 15*365))
    registered_age = int((datetime.now() - registered_date).days / 365.25)
    
    # ID
    ssn = f"{random.randint(100, 999)}-{random.randint(10, 99)}-{random.randint(1000, 9999)}"
    
    # Pictures
    gender_pic = "men" if gender == "male" else "women"
    pic_id = random.randint(1, 99)
    
    user = {
        "gender": gender,
        "name": {
            "title": title,
            "first": first_name,
            "last": last_name
        },
        "location": {
            "street": {
                "number": street_number,
                "name": street_name
            },
            "city": city,
            "state": state,
            "country": country,
            "postcode": postcode,
            "coordinates": {
                "latitude": latitude,
                "longitude": longitude
            },
            "timezone": {
                "offset": random.choice(["+1:00", "+2:00", "+3:00", "+4:00", "+5:00", "-1:00", "-2:00", "-3:00", "-4:00", "-5:00"]),
                "description": random.choice(["Eastern Time", "Central Time", "Mountain Time", "Pacific Time", "GMT", "CET", "JST"])
            }
        },
        "email": email,
        "login": {
            "uuid": str(uuid.uuid4()),
            "username": username,
            "password": password,
            "salt": salt,
            "md5": md5_hash,
            "sha1": sha1_hash,
            "sha256": sha256_hash
        },
        "dob": {
            "date": birth_date.strftime("%Y-%m-%dT%H:%M:%S.%fZ"),
            "age": age
        },
        "registered": {
            "date": registered_date.strftime("%Y-%m-%dT%H:%M:%S.%fZ"),
            "age": registered_age
        },
        "phone": phone,
        "cell": cell,
        "id": {
            "name": "SSN",
            "value": ssn
        },
        "picture": {
            "large": f"https://randomuser.me/api/portraits/{gender_pic}/{pic_id}.jpg",
            "medium": f"https://randomuser.me/api/portraits/med/{gender_pic}/{pic_id}.jpg",
            "thumbnail": f"https://randomuser.me/api/portraits/thumb/{gender_pic}/{pic_id}.jpg"
        },
        "nat": random.choice(NATIONALITIES)
    }
    
    return user

@app.route('/api', methods=['GET'])
def get_users():
    """Generate mock users matching RandomUser API format"""
    # Get parameters
    results = int(request.args.get('results', 1))
    
    # Support high-volume requests up to 500K for enterprise processing
    results = min(results, 500000)  # Max 500K users per request for batch processing
    
    # Generate users
    users = [generate_user() for _ in range(results)]
    
    # Generate response
    response = {
        "results": users,
        "info": {
            "seed": f"{random.randint(10000000, 99999999):08x}",
            "results": results,
            "page": 1,
            "version": "1.4"
        }
    }
    
    return jsonify(response)

@app.route('/health', methods=['GET'])
def health_check():
    """Health check endpoint"""
    return jsonify({"status": "healthy", "service": "mock-randomuser-api"})

@app.route('/', methods=['GET'])
def root():
    """Root endpoint with API info"""
    return jsonify({
        "service": "Mock RandomUser API",
        "version": "1.0.0",
        "endpoints": {
            "/api": "Generate mock users (supports ?results=N parameter)",
            "/health": "Health check",
            "/": "This info page"
        },
        "example": "/api?results=10"
    })

if __name__ == '__main__':
    app.run(host='0.0.0.0', port=3000, debug=False)
