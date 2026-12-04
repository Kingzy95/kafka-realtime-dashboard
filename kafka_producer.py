import time
import hashlib
import logging
import json
import os
import random
from typing import List, Dict, Optional
from datetime import datetime, timedelta
from collections import deque
import requests
from bs4 import BeautifulSoup
from confluent_kafka import Producer

# Configuration du logging
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(levelname)s - %(message)s',
    datefmt='%Y-%m-%d %H:%M:%S'
)
logger = logging.getLogger(__name__)


class CryptoNewsCollector:
    # Sources d'actualités crypto
    SOURCES = {
        'coingecko': "https://api.coingecko.com/api/v3/news",
        'cointelegraph': "https://cointelegraph.com/rss",
        'coindesk': "https://www.coindesk.com/arc/outboundfeeds/rss/",
        'bitcoinist': "https://bitcoinist.com/feed/",
        'cryptopotato': "https://cryptopotato.com/feed/"
    }

    def __init__(self):
        """Initialisation du collecteur de news"""
        self.conf = {'bootstrap.servers': os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")}
        self.producer = Producer(**self.conf)
        self.sent_messages = deque(maxlen=1000)
        self.start_time = datetime.now()
        self.total_messages = 0
        self.success_count = 0
        self.error_count = 0
        self.last_run = None
        self.delivery_count = 0
        self.headers = {
            'User-Agent': 'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/91.0.4472.124 Safari/537.36',
            'Accept': 'text/html,application/xhtml+xml,application/xml;q=0.9,image/webp,*/*;q=0.8',
            'Accept-Language': 'en-US,en;q=0.5',
            'Referer': 'https://www.google.com/',
            'DNT': '1',
            'Connection': 'keep-alive',
            'Upgrade-Insecure-Requests': '1'
        }
        self.load_state()

        # Appel de la fonction pour créer le topic si nécessaire
        self.create_topic_if_not_exists()

    def create_topic_if_not_exists(self):
        """Vérifie si le topic Kafka existe, sinon le crée"""
        try:
            metadata = self.producer.list_topics(timeout=10)
            if 'crypto_news' not in metadata.topics:
                # Le topic n'existe pas, donc on le crée
                logger.info("Topic 'crypto_news' n'existe pas, création...")
                self.producer.create_topics(['crypto_news'])
            else:
                logger.info("Le topic 'crypto_news' existe déjà.")
        except Exception as e:
            logger.error(f"Erreur lors de la vérification/création du topic: {str(e)}")

    def delivery_report(self, err, msg):
        """Callback pour les rapports de livraison Kafka"""
        if err is not None:
            logger.error(f'Erreur de livraison: {err}')
        else:
            self.delivery_count += 1

    @staticmethod
    def hash_message(message: str) -> str:
        """Génère un hash unique pour un message"""
        return hashlib.md5(message.encode()).hexdigest()

    def clean_old_messages(self):
        """Nettoie les messages plus vieux que 24h"""
        now = datetime.now()
        self.sent_messages = deque(
            [(msg, ts) for msg, ts in self.sent_messages
             if now - ts < timedelta(hours=24)],
            maxlen=1000
        )

    def save_state(self):
        """Sauvegarde l'état du collecteur"""
        state = {
            'sent_messages': [[msg, ts.isoformat()] for msg, ts in self.sent_messages],
            'start_time': self.start_time.isoformat(),
            'total_messages': self.total_messages,
            'success_count': self.success_count,
            'error_count': self.error_count
        }
        try:
            with open('collector_state.json', 'w', encoding='utf-8') as f:
                json.dump(state, f, ensure_ascii=False, indent=2)
            logger.debug("État sauvegardé avec succès")
        except Exception as e:
            logger.error(f"Erreur lors de la sauvegarde de l'état: {str(e)}")

    def load_state(self):
        """Charge l'état précédent du collecteur"""
        try:
            if not os.path.exists('collector_state.json'):
                logger.info("Aucun état précédent trouvé, démarrage à zéro")
                return

            with open('collector_state.json', 'r', encoding='utf-8') as f:
                try:
                    state = json.load(f)
                    if not isinstance(state, dict):
                        raise ValueError("Format de fichier incorrect")

                    self.sent_messages = deque(
                        [(msg, datetime.fromisoformat(ts))
                         for msg, ts in state.get('sent_messages', [])],
                        maxlen=1000
                    )
                    self.start_time = datetime.fromisoformat(state.get('start_time', datetime.now().isoformat()))
                    self.total_messages = state.get('total_messages', 0)
                    self.success_count = state.get('success_count', 0)
                    self.error_count = state.get('error_count', 0)
                    logger.info("État précédent chargé avec succès")
                except json.JSONDecodeError:
                    logger.warning("Fichier d'état corrompu, démarrage à zéro")
                    os.remove('collector_state.json')
                except Exception as e:
                    logger.error(f"Erreur de parsing du fichier d'état: {str(e)}")
        except Exception as e:
            logger.error(f"Erreur lors du chargement de l'état: {str(e)}")

    @staticmethod
    def format_duration(seconds):
        """Formate une durée en secondes en format lisible"""
        days = seconds // (24 * 3600)
        seconds = seconds % (24 * 3600)
        hours = seconds // 3600
        seconds %= 3600
        minutes = seconds // 60
        seconds %= 60
        return f"{int(days)}j {int(hours)}h {int(minutes)}m {int(seconds)}s"

    def fetch_crypto_news_from_api(self) -> List[Dict]:
        """Récupère les news depuis l'API CoinGecko"""
        try:
            response = requests.get(
                self.SOURCES['coingecko'],
                headers=self.headers,
                timeout=10
            )
            response.raise_for_status()
            return response.json().get('data', [])
        except Exception as e:
            logger.error(f"Erreur API CoinGecko: {str(e)}")
            return []

    def fetch_rss_feed(self, source: str, url: str) -> List[Dict]:
        """Récupère les news depuis un flux RSS"""
        try:
            response = requests.get(url, headers=self.headers, timeout=10)
            response.raise_for_status()

            soup = BeautifulSoup(response.content, 'xml')
            items = soup.find_all('item')

            return [{
                'title': item.title.text,
                'url': item.link.text if item.link else item.guid.text
            } for item in items if item.title and (item.link or item.guid)]

        except Exception as e:
            logger.error(f"Erreur lors de la récupération du flux RSS {source}: {str(e)}")
            return []

    def fetch_all_sources(self) -> List[Dict]:
        """Récupère les news de toutes les sources"""
        all_news = []

        # CoinGecko API
        api_news = self.fetch_crypto_news_from_api()
        all_news.extend(api_news)
        logger.debug(f"Récupéré {len(api_news)} articles de CoinGecko")

        # Sources RSS
        rss_sources = {k: v for k, v in self.SOURCES.items() if k != 'coingecko'}

        for source, url in rss_sources.items():
            news = self.fetch_rss_feed(source, url)
            all_news.extend(news)
            if news:
                logger.debug(f"Récupéré {len(news)} articles de {source}")

        return all_news

    def print_stats(self):
        """Affiche les statistiques globales"""
        now = datetime.now()
        runtime = (now - self.start_time).total_seconds()
        hours = max(runtime / 3600, 0.1)  # évite la division par zéro

        last_run_str = "Jamais" if not self.last_run else \
            f"il y a {(now - self.last_run).seconds} secondes"

        stats = (
            "\n=== Statistiques du Collecteur ===\n"
            f"Temps de fonctionnement: {self.format_duration(runtime)}\n"
            f"Dernière exécution: {last_run_str}\n"
            f"\nPerformance:\n"
            f"- Total articles collectés: {self.total_messages:,}\n"
            f"- Moyenne: {self.total_messages / hours:.1f} articles/heure\n"
            f"- Taux de succès: {(self.success_count / (self.success_count + self.error_count) * 100):.1f}% " if (
                                                                                                                                     self.success_count + self.error_count) > 0 else "N/A"
            f"\n\nÉtat actuel:\n"
            f"- Messages en cache: {len(self.sent_messages)}\n"
            f"- Succès: {self.success_count:,}\n"
            f"- Erreurs: {self.error_count:,}\n"
            f"===================================\n"
        )

        logger.info(stats)

    def send_news_to_kafka(self):
        """Collecte et envoie les news à Kafka"""
        try:
            start_time = time.time()
            self.delivery_count = 0
            self.last_run = datetime.now()

            # Nettoyage des vieux messages
            self.clean_old_messages()

            # Collecte des news via scraping
            news_list = self.fetch_crypto_news_via_scraping()

            new_articles = 0
            for news in news_list:
                if isinstance(news, dict) and all(k in news for k in ('title', 'url', 'source')):
                    message = f"{news['title']} - {news['url']}"
                    message_hash = self.hash_message(message)

                    if not any(message_hash == msg[0] for msg in self.sent_messages):
                        new_articles += 1
                        logger.debug(f"Nouvel article: {message[:100]}...")

                        # Dynamically create the topic name based on the source
                        topic_name = f"crypto_news_{news['source'].lower()}"

                        self.producer.produce(
                            topic_name,  # Send the message to the source-specific topic
                            key='news',
                            value=message,
                            callback=self.delivery_report
                        )
                        self.sent_messages.append((message_hash, datetime.now()))
                        self.total_messages += 1

            self.producer.flush()
            execution_time = time.time() - start_time

            if new_articles > 0:
                self.success_count += 1
                logger.info(
                    f"Résumé: {new_articles:,} nouveaux articles envoyés "
                    f"en {execution_time:.2f}s - "
                    f"Vitesse: {new_articles / execution_time:.1f} articles/s"
                )
            else:
                logger.debug("Aucun nouvel article trouvé dans ce cycle")

            self.save_state()

        except Exception as e:
            self.error_count += 1
            logger.error(f"Erreur lors de l'envoi: {str(e)}")

    def fetch_crypto_news_via_scraping(self) -> List[Dict]:
        """Récupère les news via scraping"""
        all_news = []

        # Decrypt (on garde car ça marche)
        try:
            response = requests.get(
                "https://decrypt.co/news",
                headers=self.headers,
                timeout=10
            )
            soup = BeautifulSoup(response.text, 'html.parser')
            articles = soup.find_all('article')

            for article in articles:
                try:
                    title_element = article.find('h3')
                    link_element = article.find('a')

                    if title_element and link_element:
                        title = title_element.get_text().strip()
                        url = link_element.get('href')

                        all_news.append({
                            'title': title,
                            'url': url,
                            'source': 'Decrypt'
                        })
                except Exception as e:
                    logger.debug(f"Erreur parsing article Decrypt: {e}")

            logger.info(f"Récupéré {len(articles)} articles de Decrypt")

        except Exception as e:
            logger.error(f"Erreur scraping Decrypt: {str(e)}")

        time.sleep(random.uniform(1, 3))

        # Newsbtc
        try:
            response = requests.get(
                "https://www.newsbtc.com/news/",
                headers=self.headers,
                timeout=10
            )
            soup = BeautifulSoup(response.text, 'html.parser')
            articles = soup.find_all('div', class_='jeg_postblock_content')

            for article in articles:
                try:
                    title_element = article.find('h3', class_='jeg_post_title')
                    link_element = title_element.find('a') if title_element else None

                    if title_element and link_element:
                        title = title_element.get_text().strip()
                        url = link_element.get('href')

                        all_news.append({
                            'title': title,
                            'url': url,
                            'source': 'Newsbtc'
                        })
                except Exception as e:
                    logger.debug(f"Erreur parsing article Newsbtc: {e}")

            logger.info(f"Récupéré {len(articles)} articles de Newsbtc")

        except Exception as e:
            logger.error(f"Erreur scraping Newsbtc: {str(e)}")

        time.sleep(random.uniform(1, 3))

        # CryptoNews
        try:
            response = requests.get(
                "https://fr.cryptonews.com/",
                headers=self.headers,
                timeout=10
            )
            soup = BeautifulSoup(response.text, 'html.parser')
            articles = soup.find_all('article', class_='news-item')

            for article in articles:
                try:
                    title_element = article.find('h3', class_='news-item__title')
                    link_element = title_element.find('a') if title_element else None

                    if title_element and link_element:
                        title = title_element.get_text().strip()
                        url = 'https://fr.cryptonews.com' + link_element.get('href')

                        all_news.append({
                            'title': title,
                            'url': url,
                            'source': 'CryptoNews'
                        })
                except Exception as e:
                    logger.debug(f"Erreur parsing article CryptoNews: {e}")

            logger.info(f"Récupéré {len(articles)} articles de CryptoNews")

        except Exception as e:
            logger.error(f"Erreur scraping CryptoNews: {str(e)}")

        # Ajout de debug pour voir le HTML des pages
        logger.debug("HTML source pour debug:")
        for source in ['Newsbtc', 'CryptoNews']:
            try:
                if source == 'Newsbtc':
                    url = "https://www.newsbtc.com/news/"
                else:
                    url = "https://fr.cryptonews.com/"

                response = requests.get(url, headers=self.headers, timeout=10)
                logger.debug(f"\n{source} HTML:\n{response.text[:500]}...")
            except Exception as e:
                logger.error(f"Erreur debug {source}: {str(e)}")

        # Stats finales
        sources_stats = {}
        for news in all_news:
            source = news['source']
            sources_stats[source] = sources_stats.get(source, 0) + 1

        stats_message = "\nArticles par source:"
        for source, count in sources_stats.items():
            stats_message += f"\n- {source}: {count}"

        logger.info(f"Total articles scrapés: {len(all_news)}")
        logger.info(stats_message)

        return all_news


def main():
    collector = CryptoNewsCollector()
    logger.info("Démarrage du collecteur de news crypto")

    try:
        while True:
            collector.send_news_to_kafka()
            collector.print_stats()
            time.sleep(60)
    except KeyboardInterrupt:
        logger.info("Arrêt du collecteur")
        collector.save_state()
        collector.print_stats()
    except Exception as e:
        logger.error(f"Erreur principale: {str(e)}")
        collector.save_state()


if __name__ == "__main__":
    main()