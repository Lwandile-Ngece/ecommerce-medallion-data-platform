import { Component, OnInit } from '@angular/core';
import { CommonModule } from '@angular/common';
import { HttpClient } from '@angular/common/http';

interface Customer {
  customerId: number;
  firstName: string;
  lastName: string;
  email: string;
  city: string;
  country: string;
}

@Component({
  selector: 'app-root',
  standalone: true,
  imports: [CommonModule],
  template: `
    <main>
      <h1>Ecommerce Customer Overview</h1>
      <p>Connected to the Spring Boot API and PostgreSQL-backed data.</p>
      <p *ngIf="errorMessage" class="error">{{ errorMessage }}</p>
      <table *ngIf="customers.length; else loading">
        <thead>
          <tr>
            <th>ID</th>
            <th>Name</th>
            <th>Email</th>
            <th>City</th>
            <th>Country</th>
          </tr>
        </thead>
        <tbody>
          <tr *ngFor="let customer of customers">
            <td>{{ customer.customerId }}</td>
            <td>{{ customer.firstName }} {{ customer.lastName }}</td>
            <td>{{ customer.email }}</td>
            <td>{{ customer.city }}</td>
            <td>{{ customer.country }}</td>
          </tr>
        </tbody>
      </table>
      <ng-template #loading>
        <p>Loading customers...</p>
      </ng-template>
    </main>
  `,
  styles: [
    `main { font-family: Arial, sans-serif; padding: 2rem; } table { border-collapse: collapse; width: 100%; } th, td { border: 1px solid #ddd; padding: 0.75rem; text-align: left; } th { background: #f5f5f5; } .error { color: #b91c1c; background: #fee2e2; padding: 0.75rem; border-radius: 0.25rem; }`
  ]
})
export class AppComponent implements OnInit {
  customers: Customer[] = [];
  errorMessage = '';

  constructor(private http: HttpClient) {}

  ngOnInit(): void {
    this.http.get<Customer[]>('http://localhost:8082/api/customers').subscribe({
      next: (data) => {
        this.customers = data;
        this.errorMessage = '';
      },
      error: (err) => {
        console.error('Failed to load customers', err);
        this.errorMessage = 'Unable to reach the backend API. Make sure the Spring Boot app is running on port 8080.';
      }
    });
  }
}
