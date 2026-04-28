from flask import Flask, render_template
import subprocess
import os

app = Flask(__name__)

@app.route('/')
def index():
    return render_template('index.html')

@app.route('/analyse')
def analyse():
    # Lancer l'analyse PySpark
    subprocess.Popen(['python3', '/home/eya/projet_bigdata/analyse.py'])
    return render_template('index.html', message="Analyse en cours...")

if __name__ == '__main__':
    app.run(debug=True, host='0.0.0.0', port=5000)
