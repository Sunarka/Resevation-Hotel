from locust import HttpUser, task, between
import random


class DemoUser(HttpUser):

    wait_time = between(1, 3)

    @task
    def random_request(self):

        endpoint = random.choice([
            "/reserveRoom",
            "/hotelReport"
        ])

        self.client.get(endpoint)