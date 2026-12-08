import csv
import random
import uuid
from collections.abc import Iterator
from dataclasses import dataclass
from pathlib import Path

from .generator import Event, EventGenerator


@dataclass
class Session:
    user_id: int
    session_id: str
    device_id: str
    is_fraudulent: bool


class SessionGenerator:
    """
    Generates realistic e-commerce user sessions.

    A session follows a probabilistic state machine rather than
    generating completely independent events.
    """

    FRAUD_RATE = 0.02

    def __init__(
        self,
        event_generator: EventGenerator,
        seed: int | None = None,
        fraud_rate: float = FRAUD_RATE,
    ):
        if not 0 <= fraud_rate <= 1:
            raise ValueError("fraud_rate must be between 0 and 1")
        self.fraud_rate = fraud_rate
        self.event_generator = event_generator
        self.random = random.Random(seed)
        with Path(__file__).with_name("products.csv").open(newline="", encoding="utf-8") as catalog:
            self.products = [
                (row["product_id"], row["merchant_id"], float(row["amount"]))
                for row in csv.DictReader(catalog)
            ]

    def _create_session(self) -> Session:
        user_id = self.random.randint(1, 100_000)

        return Session(
            user_id=user_id,
            session_id=str(uuid.uuid4()),
            device_id=str(uuid.uuid4()),
            is_fraudulent=self.random.random() < self.fraud_rate,
        )

    def generate_session(self) -> Iterator[Event]:
        session = self._create_session()

        yield from self._deliver(self.event_generator.user_registered(
            user_id=session.user_id,
            session_id=session.session_id,
            device_id=session.device_id,
        ))
        if session.is_fraudulent:
            yield from self._generate_fraudulent_session(session)
            return

        amount = 0
        for _ in range(self.random.randint(1, 6)):
            product_id, merchant_id, price = self.random.choice(self.products)

            yield from self._deliver(
                self.event_generator.product_viewed(
                    user_id=session.user_id,
                    session_id=session.session_id,
                    device_id=session.device_id,
                    product_id=product_id,
                    merchant_id=merchant_id,
                )
            )

            # 10% of product views lead to a cart addition.
            if self.random.random() > 0.1:
                continue

            amount += price

            yield from self._deliver(
                self.event_generator.product_added_to_cart(
                    user_id=session.user_id,
                    session_id=session.session_id,
                    device_id=session.device_id,
                    product_id=product_id,
                    merchant_id=merchant_id,
                )
            )

        # Some users abandon their cart.
        if self.random.random() > 0.4 or amount == 0:
            return

        yield from self._deliver(
            self.event_generator.checkout_started(
                user_id=session.user_id,
                session_id=session.session_id,
                device_id=session.device_id,
            )
        )

        payment = self.event_generator.payment_attempted(
            user_id=session.user_id,
            session_id=session.session_id,
            device_id=session.device_id,
            amount=round(amount, 2),
        )

        yield from self._deliver(payment)

        # 85% successful payment.
        if self.random.random() < 0.85:
            completed = self.event_generator.payment_completed(
                user_id=session.user_id,
                session_id=session.session_id,
                device_id=session.device_id,
                amount=payment.amount,
                payment_method=payment.payment_method,
            )

            yield from self._deliver(completed)

            # Small percentage of successful transactions get refunded.
            if self.random.random() < 0.05:
                refund_amount = round(
                    payment.amount
                    * self.random.uniform(0.25, 1.0),
                    2,
                )

                yield from self._deliver(
                    self.event_generator.refund_created(
                        user_id=session.user_id,
                        session_id=session.session_id,
                        device_id=session.device_id,
                        amount=refund_amount,
                    )
                )

        else:
            failed = self.event_generator.payment_failed(
                user_id=session.user_id,
                session_id=session.session_id,
                device_id=session.device_id,
                amount=payment.amount,
                payment_method=payment.payment_method,
            )

            yield from self._deliver(failed)

            # 40% of failed payments are retried.
            if self.random.random() < 0.40:
                retry = self.event_generator.payment_attempted(
                    user_id=session.user_id,
                    session_id=session.session_id,
                    device_id=session.device_id,
                    amount=amount
                )

                # Keep the same merchant/payment characteristics
                # for a retry.
                retry.amount = payment.amount
                retry.merchant_id = payment.merchant_id
                retry.payment_method = payment.payment_method

                yield from self._deliver(retry)

                # 70% of retries succeed.
                if self.random.random() < 0.70:
                    yield from self._deliver(
                        self.event_generator.payment_completed(
                            user_id=session.user_id,
                            session_id=session.session_id,
                            device_id=session.device_id,
                            amount=retry.amount,
                            payment_method=retry.payment_method,
                        )
                    )

    def _generate_fraudulent_session(self, session: Session) -> Iterator[Event]:
        """Emit suspicious ordinary events, keeping the fraud label internal."""
        product_id, merchant_id, price = self.random.choice(self.products)
        context = dict(
            user_id=session.user_id,
            session_id=session.session_id,
            device_id=session.device_id,
        )
        item = dict(product_id=product_id, merchant_id=merchant_id)
        yield self.event_generator.product_viewed(**context, **item)
        yield self.event_generator.product_added_to_cart(**context, **item)
        yield self.event_generator.checkout_started(**context)

        # Card testing uses small charges; large purchase attempts use a
        # substantial multiple of the catalog price. Both have high velocity.
        card_testing = self.random.choice([True, False])
        amount = round(self.random.uniform(1, 5) if card_testing else
                       price * self.random.uniform(20, 50), 2)
        attempt_count = self.random.randint(6, 12)
        for attempt in range(attempt_count):
            payment = self.event_generator.payment_attempted(
                **context, amount=amount, payment_method="card",
            )
            yield payment
            # Most attempts fail; occasionally the final attempt succeeds.
            if attempt == attempt_count - 1 and self.random.random() < 0.25:
                outcome = self.event_generator.payment_completed(
                    **context, amount=amount, payment_method=payment.payment_method,
                )
            else:
                outcome = self.event_generator.payment_failed(
                    **context, amount=amount, payment_method=payment.payment_method,
                    failure_reason=self.random.choice(["card_declined", "fraud_suspected"]),
                )
            yield outcome

    def _deliver(self, event: Event) -> Iterator[Event]:
        yield event
        if self.random.random() < 0.02:
            yield event
