# Χρονική μετατόπιση Spark jobs στο ελληνικό δίκτυο

Επέκταση του Wiesner et al., *Let's Wait Awhile* (ACM Middleware 2021) για την Ελλάδα,
με πραγματικά Spark jobs και μετρημένη ενέργεια. Μάθημα «Τεχνολογίες Ανάλυσης Μεγάλων Δεδομένων», ΠΜΣ Data and Web Science, ΑΠΘ 2026–27.

**Συγγραφείς:** Δήμητρα Κρυωνίδου (dkryonic@csd.auth.gr), Δημήτρης Νοχός Γρίβας (dnochos@csd.auth.gr)

**Αποθετήριο:** https://github.com/dimi-kri/carbon-shifting-greece

**Άρθρο:** [`paper/main.pdf`](paper/main.pdf), *Waiting for the Sun: Temporal Shifting of Spark Batch Jobs on the Greek Power Grid* (IEEE, 6 σελίδες)

## Τι περιέχει

| Αρχείο | Τι κάνει |
| --- | --- |
| `src/load_ci.py` | Φορτώνει ένταση άνθρακα (Energy-Charts ή τα δεδομένα του άρθρου) σε ανάλυση 30 λεπτών, τοπική ώρα |
| `src/scenario1_spark.py` | Σενάριο Ι του άρθρου σε PySpark: ένα job/μέρα στη 01:00, παράθυρα ±0–8 h, θόρυβος πρόβλεψης 5%, 10 επαναλήψεις |
| `src/spark_energy_job.py` | Νυχτερινό ETL job σε PySpark με μέτρηση διάρκειας και kWh (CodeCarbon) |
| `src/absolute_emissions.py` | Μετατρέπει τα ποσοστά σε kg CO₂ με βάση τη μετρημένη ισχύ του job |
| `src/plots.py` | Διαγράμματα για γρήγορο έλεγχο (ελληνικά) |
| `src/paper_figures.py` | Τα διαγράμματα του άρθρου (`paper/figures/*.pdf`) |
| `data/` | Ωριαία ένταση άνθρακα 2024 για GR, DE, FR |
| `results/` | Όλα τα αποτελέσματα (CSV, PNG) και η μέτρηση ενέργειας (`benchmark.json`) |
| `paper/` | Το άρθρο σε LaTeX (IEEEtran), οι αναφορές και τα διαγράμματα |

## Εγκατάσταση

Χρειάζεται Python 3.10+ και Java 17.

```bash
pip install -r requirements.txt
```

## Εκτέλεση

**1. Έλεγχος αναπαραγωγής με τα δεδομένα του άρθρου (2020)**

```bash
git clone https://github.com/dos-group/lets-wait-awhile.git ../lets-wait-awhile
python src/scenario1_spark.py --source paper --data-dir ../lets-wait-awhile/data \
    --zones DE FR GB CA --year 2020 --out results/paper2020
python src/plots.py results/paper2020
```

**2. Μέτρηση ενέργειας του Spark job**

```bash
python src/spark_energy_job.py --rows 20000000 --repeats 5 --out results/benchmark.json
```

**3. Ελλάδα, Γερμανία, Γαλλία 2024**

Το `data/ci_2024_GR_DE_FR_energycharts.csv` περιέχει ωριαία ένταση άνθρακα, υπολογισμένη από την παραγωγή ανά καύσιμο του [Energy-Charts API](https://api.energy-charts.info/) (Fraunhofer ISE, δεδομένα ENTSO-E) με τους συντελεστές κύκλου ζωής IPCC του άρθρου (`compute_carbon_intensity.py` των συγγραφέων). Αντλήσεις, εξαγωγές και φορτίο εξαιρούνται.

```bash
python src/scenario1_spark.py --source energycharts --file data/ci_2024_GR_DE_FR_energycharts.csv \
    --zones GR DE FR --year 2024 --job-kwh results/benchmark.json --out results/greece2024
python src/plots.py results/greece2024
```

**4. Διαγράμματα του άρθρου**

```bash
python src/paper_figures.py
```

Σε Windows χρησιμοποιήστε `\` αντί για `/` στις διαδρομές και τρέξτε πρώτα `set PYSPARK_PYTHON=python`.

## Κύριο αποτέλεσμα (2024, θόρυβος πρόβλεψης 5%)

| Παράθυρο | Ελλάδα | Γερμανία | Γαλλία |
| --- | --- | --- | --- |
| ±2 h | 7,2% | 2,7% | 3,5% |
| ±4 h | 12,7% | 4,9% | 4,6% |
| ±6 h | 18,4% | 10,7% | 4,8% |
| ±8 h | 40,2% | 24,7% | 5,4% |

## Μετρημένη ενέργεια Spark job

Intel Core Ultra 5 235 (Windows, CodeCarbon σε εκτίμηση `machine`), 20 εκατ. γραμμές, 5 επαναλήψεις:
3,4 s και 0,066 Wh ανά εκτέλεση, δηλαδή μέση ισχύς 70 W. Ένα νυχτερινό job 30 λεπτών = 35 Wh.

```bash
python src/absolute_emissions.py results/benchmark.json results/greece2024
```

Ελλάδα, ένα job/νύχτα για το 2024: 4,74 kg CO₂ χωρίς μετατόπιση, 2,84 kg με παράθυρο ±8 h (−1,91 kg).

## Έλεγχος: αναπαραγωγή του άρθρου

Μείωση εκπομπών για παράθυρο ±8 h και θόρυβο 5%, δεδομένα 2020:

| Περιοχή | Άρθρο (Σχ. 8) | Αυτός ο κώδικας |
| --- | --- | --- |
| Καλιφόρνια | 33,7% | 34,3% |
| Γερμανία | 11,2% | 11,4% |
| Μ. Βρετανία | 7,4% | 7,5% |
| Γαλλία | 4,1% | 5,4% |

## Σημειώσεις μεθόδου

- Η ένταση υπολογίζεται από την εγχώρια παραγωγή, χωρίς εισαγωγές (το άρθρο για τη Γερμανία μετρά και εισαγωγές). Είναι περιορισμός της ανάλυσης.
- Οι εκπομπές ενός job = kWh × ένταση άνθρακα. Επειδή η ενέργεια του job δεν αλλάζει με την ώρα εκτέλεσης, το ποσοστό μείωσης εξαρτάται μόνο από την ένταση· τα kWh δίνουν τα απόλυτα γραμμάρια CO₂.
- Σε Linux με Intel/AMD το CodeCarbon διαβάζει τους μετρητές RAPL· αλλιώς εκτιμά από το TDP.

## Χρήση εργαλείων τεχνητής νοημοσύνης

Συμβουλευτήκαμε το Claude (Anthropic) κατά την εργασία, για βοήθεια στον κώδικα, στην επεξεργασία των δεδομένων και στη διατύπωση του άρθρου. Ελέγξαμε και επαληθεύσαμε ό,τι μας πρότεινε: όλα τα αποτελέσματα προκύπτουν από τον κώδικα αυτού του αποθετηρίου, τον οποίο τρέξαμε και ελέγξαμε εμείς.
