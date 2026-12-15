package dev.rentalproof;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.scheduling.annotation.EnableScheduling;

@SpringBootApplication
@EnableScheduling
public class RentalProofApplication {

	public static void main(String[] args) {
		SpringApplication.run(RentalProofApplication.class, args);
	}

}
